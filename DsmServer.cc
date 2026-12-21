#include "DsmServer.h"

Define_Module(DsmServer);

DsmServer::~DsmServer() {
    cancelAndDelete(startPingTimer);
    cancelAndDelete(pingTickTimer);
    cancelAndDelete(timeoutCheckTimer);
}

void DsmServer::initialize() {
    numNodes = par("numNodes");
    memSize = par("memSize");
    backupNodeId = par("backupNodeId");
    d4 = par("d4");
    pingInterval = par("pingInterval");
    pingTimeout = par("pingTimeout");

    ownerDir.assign(memSize, 1);
    node5Failed = false;
    failoverDone = false;

    // Initialisation des gates et de l'annuaire : nœud i possède 4*(i-1) .. 4*(i-1)+3
    for (int k = 0; k < gateSize("out"); ++k) {
        cGate *g = gate("out", k)->getPathEndGate();
        cModule *ownerMod = g ? g->getOwnerModule() : nullptr;
        int id = (ownerMod && ownerMod->hasPar("nodeId")) ? (int)ownerMod->par("nodeId") : (k + 1);
        nodeOutGateIdx[id] = k;
        aliveNodes.insert(id);
    }

    for (int idx = 0; idx < memSize; ++idx) {
        int owner = (idx / 4) + 1;
        if (owner > numNodes) owner = numNodes;
        ownerDir[idx] = owner;
    }

    startPingTimer = new cMessage("startPingTimer");
    pingTickTimer = new cMessage("pingTickTimer");
    timeoutCheckTimer = new cMessage("timeoutCheckTimer");

    scheduleAt(d4, startPingTimer);

    EV_INFO << "[SERVER] Initialisé avec " << numNodes << " nœuds et " << memSize << " cases.\n";
}

void DsmServer::sendToNode(int targetNodeId, DsmMessage *msg) {
    auto it = nodeOutGateIdx.find(targetNodeId);
    if (it == nodeOutGateIdx.end()) {
        EV_WARN << "[SERVER] Gate introuvable pour le nœud " << targetNodeId << "\n";
        delete msg;
        return;
    }
    msg->setSrcId(0);
    msg->setDestId(targetNodeId);
    send(msg, "out", it->second);
}

void DsmServer::handleDirQuery(DsmMessage *msg) {
    int idx = msg->getIndex();
    int reqId = msg->getReqId();
    int requester = msg->getSrcId();

    int currentOwner = (idx >= 0 && idx < memSize) ? ownerDir[idx] : -1;
    if (currentOwner == 5 && node5Failed && failoverDone) {
        currentOwner = backupNodeId;
        ownerDir[idx] = backupNodeId;
    }

    DsmMessage *reply = new DsmMessage("DIR_REPLY");
    reply->setKind(MSG_DIR_REPLY);
    reply->setIndex(idx);
    reply->setOwnerId(currentOwner);
    reply->setReqId(reqId);

    EV_INFO << "[SERVER] DIR_QUERY de Nœud " << requester << " pour case " << idx
            << " -> propriétaire = " << currentOwner << "\n";

    sendToNode(requester, reply);
    delete msg;
}

void DsmServer::handleDirUpdate(DsmMessage *msg) {
    int idx = msg->getIndex();
    int newOwner = msg->getOwnerId();
    if (idx >= 0 && idx < memSize && aliveNodes.count(newOwner)) {
        ownerDir[idx] = newOwner;
        EV_INFO << "[SERVER] DIR_UPDATE : case " << idx << " appartient désormais au Nœud " << newOwner << "\n";
    }
    delete msg;
}

void DsmServer::handlePong(DsmMessage *msg) {
    int sender = msg->getSrcId();
    pendingPingSentAt.erase(sender);
    EV_DETAIL << "[SERVER] PONG reçu du Nœud " << sender << "\n";
    delete msg;
}

void DsmServer::performFailoverNode5() {
    if (failoverDone) return;
    failoverDone = true;
    aliveNodes.erase(5);

    IntVector failedIndices;
    for (int idx = 16; idx <= 19 && idx < memSize; ++idx) {
        ownerDir[idx] = backupNodeId;
        failedIndices.push_back(idx);
    }

    EV_WARN << "[SERVER] FAILOVER : Nœud 5 déclaré en panne. Cases 16..19 transférées au Nœud "
            << backupNodeId << " et annuaire mis à jour.\n";

    DsmMessage *takeover = new DsmMessage("FAILOVER_TAKEOVER");
    takeover->setKind(MSG_FAILOVER_TAKEOVER);
    takeover->setOwnerId(backupNodeId);
    takeover->setIndices(failedIndices);
    sendToNode(backupNodeId, takeover);
}

void DsmServer::handleMessage(cMessage *msg) {
    if (msg == startPingTimer) {
        scheduleAt(simTime(), pingTickTimer);
        return;
    }

    if (msg == pingTickTimer) {
        if (!failoverDone) {
            DsmMessage *ping = new DsmMessage("PING");
            ping->setKind(MSG_PING);
            ping->setIndex(5);
            pendingPingSentAt[5] = simTime();
            EV_INFO << "[SERVER] t=" << simTime() << "s : envoi PING au Nœud 5\n";
            sendToNode(5, ping);

            if (!timeoutCheckTimer->isScheduled()) {
                scheduleAt(simTime() + pingTimeout, timeoutCheckTimer);
            }
            scheduleAt(simTime() + pingInterval, pingTickTimer);
        }
        return;
    }

    if (msg == timeoutCheckTimer) {
        auto it = pendingPingSentAt.find(5);
        if (!failoverDone && it != pendingPingSentAt.end()) {
            if (simTime() - it->second >= pingTimeout) {
                node5Failed = true;
                EV_WARN << "[SERVER] t=" << simTime() << "s : timeout PING, Nœud 5 muet !\n";
                performFailoverNode5();
            }
        }
        return;
    }

    DsmMessage *dsm = check_and_cast<DsmMessage *>(msg);
    switch (dsm->getKind()) {
        case MSG_DIR_QUERY:
            handleDirQuery(dsm);
            break;
        case MSG_DIR_UPDATE:
            handleDirUpdate(dsm);
            break;
        case MSG_PONG:
            handlePong(dsm);
            break;
        default:
            delete dsm;
            break;
    }
}

void DsmServer::finish() {
    EV_INFO << "[SERVER] Fin de simulation. Nœud 5 en panne = " << (node5Failed ? "oui" : "non") << "\n";
}

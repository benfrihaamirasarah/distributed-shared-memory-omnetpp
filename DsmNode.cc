#include "DsmNode.h"
#include <cstdlib>
#include <sstream>

Define_Module(DsmNode);

namespace {
std::string formatNodeSet(const std::set<int> &s) {
    std::ostringstream oss;
    oss << "{";
    bool first = true;
    for (int id : s) {
        if (!first) oss << ", ";
        oss << id;
        first = false;
    }
    oss << "}";
    return oss.str();
}
} // namespace

DsmNode::~DsmNode() {
    cancelAndDelete(timerD1);
    cancelAndDelete(timerD2);
    cancelAndDelete(timerD3);
    cancelAndDelete(timerD5);
    cancelAndDelete(timerD6);
    cancelAndDelete(timerD7);
    cancelAndDelete(timerD8);
    cancelAndDelete(crashNode5Event);
}

void DsmNode::initialize() {
    nodeId = par("nodeId");
    numNodes = par("numNodes");
    memSize = par("memSize");
    K_migrate = par("K_migrate");
    backupNodeId = par("backupNodeId");
    d1 = par("d1");
    d2 = par("d2");
    d3 = par("d3");
    d4 = par("d4");
    d5 = par("d5");

    mem.assign(memSize, 0);
    isOwner.assign(memSize, false);
    cacheValid.assign(memSize, false);
    knownOwner.assign(memSize, 1);
    copyset.assign(memSize, std::set<int>());
    accessCount.assign(memSize, 0);
    lastRequester.assign(memSize, -1);

    for (int k = 0; k < gateSize("peerOut"); ++k) {
        cGate *g = gate("peerOut", k)->getPathEndGate();
        cModule *peerMod = g ? g->getOwnerModule() : nullptr;
        if (peerMod && peerMod->hasPar("nodeId")) {
            int pid = peerMod->par("nodeId");
            peerOutGateIdx[pid] = k;
        }
    }

    // Initialisation : chaque nœud initialise ses cases avec valeurs aléatoires 0..100
    std::ostringstream initSummary;
    initSummary << "[NODE " << nodeId << "] Initialisé. Cases possédées : ";
    bool firstCase = true;
    for (int idx = 0; idx < memSize; ++idx) {
        int initOwner = (idx / 4) + 1;
        if (initOwner > numNodes) initOwner = numNodes;
        knownOwner[idx] = initOwner;
        if (initOwner == nodeId) {
            isOwner[idx] = true;
            cacheValid[idx] = true;
            mem[idx] = intrand(101); // 0..100
            if (!firstCase) initSummary << ", ";
            initSummary << "case " << idx << "=" << mem[idx];
            firstCase = false;
            if (nodeId == 5) {
                replicateNode5ToBackup(idx, mem[idx]);
            }
        }
    }
    EV_INFO << initSummary.str() << "\n";

    // Timers du scénario
    if (nodeId == 4) {
        timerD1 = new cMessage("timerD1");
        scheduleAt(d1, timerD1);
    }
    if (nodeId == 3) {
        timerD2 = new cMessage("timerD2");
        scheduleAt(d2, timerD2);
    }
    if (nodeId == 1) {
        timerD3 = new cMessage("timerD3");
        scheduleAt(d3, timerD3);
    }
    // Phase de vérification du masquage de panne (après le failover de d4)
    if (nodeId == 1) {
        timerD5 = new cMessage("timerD5");
        scheduleAt(d5, timerD5);          // lecture de la case 17
        timerD7 = new cMessage("timerD7");
        scheduleAt(d5 + 4, timerD7);      // écriture de la case 17
    }
    if (nodeId == 4) {
        timerD6 = new cMessage("timerD6");
        scheduleAt(d5 + 2, timerD6);      // lecture de la case 17
        timerD8 = new cMessage("timerD8");
        scheduleAt(d5 + 6, timerD8);      // relecture de la case 17
    }
    if (nodeId == 5) {
        // Simule la panne du nœud 5 juste avant d4 afin qu'il ne réponde plus aux PING
        crashNode5Event = new cMessage("crashNode5Event");
        scheduleAt(d4 - 0.1, crashNode5Event);
    }
}

void DsmNode::resetConsecutiveCounter(int idx) {
    if (idx >= 0 && idx < memSize) {
        accessCount[idx] = 0;
        lastRequester[idx] = -1;
    }
}

int DsmNode::createOp(PendingOp::Type type, int targetIndex, int writeValue,
                      bool writing, bool forceReread, int remainingReads) {
    int reqId = nextReqId++;
    PendingOp op;
    op.type = type;
    op.targetIndex = targetIndex;
    op.writeValue = writeValue;
    op.forceReread = forceReread;
    op.step = 0;
    op.runningSum = 0;
    op.remainingReads = remainingReads;
    op.knownStaleOwner = -1;
    op.writing = writing;
    pendingOps[reqId] = op;
    return reqId;
}

void DsmNode::sendToServer(DsmMessage *msg) {
    msg->setSrcId(nodeId);
    msg->setDestId(0);
    send(msg, "toServer");
}

void DsmNode::sendToPeer(int peerId, DsmMessage *msg) {
    auto it = peerOutGateIdx.find(peerId);
    if (it == peerOutGateIdx.end()) {
        EV_WARN << "[NODE " << nodeId << "] Pair " << peerId << " introuvable\n";
        delete msg;
        return;
    }
    msg->setSrcId(nodeId);
    msg->setDestId(peerId);
    send(msg, "peerOut", it->second);
}

void DsmNode::replicateNode5ToBackup(int idx, int val) {
    if (nodeId == 5 && backupNodeId != 5) {
        DsmMessage *sync = new DsmMessage("REPL_SYNC");
        sync->setKind(MSG_REPL_SYNC);
        sync->setIndex(idx);
        sync->setValue(val);
        sendToPeer(backupNodeId, sync);
    }
}

void DsmNode::startRemoteRead(int idx, int reqId, bool forceReread, int overrideOwner) {
    if (overrideOwner != -1) {
        knownOwner[idx] = overrideOwner;
        DsmMessage *rReq = new DsmMessage("READ_REQ");
        rReq->setKind(MSG_READ_REQ);
        rReq->setIndex(idx);
        rReq->setReqId(reqId);
        rReq->setForceReread(forceReread);
        sendToPeer(overrideOwner, rReq);
        return;
    }

    DsmMessage *q = new DsmMessage("DIR_QUERY");
    q->setKind(MSG_DIR_QUERY);
    q->setIndex(idx);
    q->setReqId(reqId);
    sendToServer(q);
}

void DsmNode::startRemoteWrite(int idx, int val, int reqId) {
    DsmMessage *q = new DsmMessage("DIR_QUERY");
    q->setKind(MSG_DIR_QUERY);
    q->setIndex(idx);
    q->setValue(val);
    q->setReqId(reqId);
    sendToServer(q);
}

void DsmNode::executeLocalOrRemoteRead(int idx, int reqId, bool forceReread) {
    if (isOwner[idx]) {
        advanceScenarioOp(reqId, mem[idx]);
        return;
    }
    if (!forceReread && cacheValid[idx]) {
        advanceScenarioOp(reqId, mem[idx]);
        return;
    }
    startRemoteRead(idx, reqId, forceReread, -1);
}

void DsmNode::executeLocalOrRemoteWrite(int idx, int val, int reqId) {
    if (isOwner[idx]) {
        // Règle 2 : invalider tous les nœuds du copyset et attendre leurs INV_ACK avant d'écrire
        std::set<int> targets = copyset[idx];
        targets.erase(nodeId);
        resetConsecutiveCounter(idx);

        if (targets.empty()) {
            mem[idx] = val;
            cacheValid[idx] = true;
            EV_INFO << "[NODE " << nodeId << "] Écriture locale (propriétaire) sur case "
                    << idx << " = " << val << " (copyset vide)\n";
            if (nodeId == 5) replicateNode5ToBackup(idx, val);
            advanceScenarioOp(reqId, val);
        } else {
            EV_INFO << "[NODE " << nodeId << "] Écriture propriétaire sur case " << idx
                    << " = " << val << ", invalidation de " << formatNodeSet(targets) << "\n";
            PendingWriteAck pw;
            pw.index = idx;
            pw.value = val;
            pw.requesterId = nodeId;
            pw.reqId = reqId;
            pw.remainingAcks = targets;
            pendingWrites[reqId] = pw;

            for (int peer : targets) {
                DsmMessage *inv = new DsmMessage("INVALIDATE");
                inv->setKind(MSG_INVALIDATE);
                inv->setIndex(idx);
                inv->setReqId(reqId);
                sendToPeer(peer, inv);
            }
        }
        return;
    }
    startRemoteWrite(idx, val, reqId);
}

void DsmNode::onDirReply(DsmMessage *msg) {
    int idx = msg->getIndex();
    int owner = msg->getOwnerId();
    int reqId = msg->getReqId();
    knownOwner[idx] = owner;

    auto itOp = pendingOps.find(reqId);
    bool forceReread = (itOp != pendingOps.end()) ? itOp->second.forceReread : false;
    bool isWrite = (itOp != pendingOps.end() && itOp->second.writing);

    if (owner == nodeId) {
        isOwner[idx] = true;
        cacheValid[idx] = true;
        if (isWrite) {
            executeLocalOrRemoteWrite(idx, itOp->second.writeValue, reqId);
        } else {
            advanceScenarioOp(reqId, mem[idx]);
        }
        delete msg;
        return;
    }

    if (isWrite) {
        DsmMessage *wReq = new DsmMessage("WRITE_REQ");
        wReq->setKind(MSG_WRITE_REQ);
        wReq->setIndex(idx);
        wReq->setValue(itOp->second.writeValue);
        wReq->setReqId(reqId);
        sendToPeer(owner, wReq);
    } else {
        DsmMessage *rReq = new DsmMessage("READ_REQ");
        rReq->setKind(MSG_READ_REQ);
        rReq->setIndex(idx);
        rReq->setReqId(reqId);
        rReq->setForceReread(forceReread);
        sendToPeer(owner, rReq);
    }

    delete msg;
}

void DsmNode::onReadReq(DsmMessage *msg) {
    int idx = msg->getIndex();
    int requester = msg->getSrcId();
    int reqId = msg->getReqId();

    if (!isOwner[idx]) {
        // Règle 3 : redirection vers le propriétaire connu si information périmée
        DsmMessage *redir = new DsmMessage("REDIRECT");
        redir->setKind(MSG_REDIRECT);
        redir->setIndex(idx);
        redir->setOwnerId(knownOwner[idx]);
        redir->setReqId(reqId);
        redir->setForceReread(msg->getForceReread());
        EV_INFO << "[NODE " << nodeId << "] REDIRECT Nœud " << requester
                << " vers propriétaire " << knownOwner[idx] << " pour case " << idx << "\n";
        sendToPeer(requester, redir);
        delete msg;
        return;
    }

    // Comptage des K accès distants consécutifs du même demandeur
    if (lastRequester[idx] == requester) {
        accessCount[idx]++;
    } else {
        lastRequester[idx] = requester;
        accessCount[idx] = 1;
    }

    EV_INFO << "[NODE " << nodeId << "] READ_REQ de Nœud " << requester << " sur case " << idx
            << " (compteur consécutif = " << accessCount[idx] << "/" << K_migrate << ")\n";

    if (accessCount[idx] >= K_migrate && requester != nodeId) {
        // Migration de propriété vers le demandeur
        isOwner[idx] = false;
        resetConsecutiveCounter(idx);
        knownOwner[idx] = requester;

        IntVector csVec(copyset[idx].begin(), copyset[idx].end());
        copyset[idx].clear();

        DsmMessage *mig = new DsmMessage("MIGRATE");
        mig->setKind(MSG_MIGRATE);
        mig->setIndex(idx);
        mig->setValue(mem[idx]);
        mig->setOwnerId(requester);
        mig->setReqId(reqId);
        mig->setCopyset(csVec);
        EV_INFO << "[NODE " << nodeId << "] MIGRATE case " << idx << " -> Nœud " << requester << "\n";
        sendToPeer(requester, mig);

        // Mise à jour de l'annuaire chez le serveur
        DsmMessage *upd = new DsmMessage("DIR_UPDATE");
        upd->setKind(MSG_DIR_UPDATE);
        upd->setIndex(idx);
        upd->setOwnerId(requester);
        sendToServer(upd);

        delete msg;
        return;
    }

    copyset[idx].insert(requester);
    DsmMessage *rep = new DsmMessage("READ_REP");
    rep->setKind(MSG_READ_REP);
    rep->setIndex(idx);
    rep->setValue(mem[idx]);
    rep->setOwnerId(nodeId);
    rep->setReqId(reqId);
    sendToPeer(requester, rep);
    delete msg;
}

void DsmNode::onReadRep(DsmMessage *msg) {
    int idx = msg->getIndex();
    int val = msg->getValue();
    int reqId = msg->getReqId();

    mem[idx] = val;
    cacheValid[idx] = true;
    knownOwner[idx] = msg->getSrcId();

    EV_INFO << "[NODE " << nodeId << "] READ_REP case " << idx << " = " << val << "\n";
    advanceScenarioOp(reqId, val);
    delete msg;
}

void DsmNode::onWriteReq(DsmMessage *msg) {
    int idx = msg->getIndex();
    int val = msg->getValue();
    int requester = msg->getSrcId();
    int reqId = msg->getReqId();

    if (!isOwner[idx]) {
        DsmMessage *redir = new DsmMessage("REDIRECT");
        redir->setKind(MSG_REDIRECT);
        redir->setIndex(idx);
        redir->setOwnerId(knownOwner[idx]);
        redir->setValue(val);
        redir->setReqId(reqId);
        sendToPeer(requester, redir);
        delete msg;
        return;
    }

    // Une écriture interrompt la suite d'accès distants consécutifs sur cette case
    resetConsecutiveCounter(idx);

    std::set<int> targets = copyset[idx];
    targets.erase(requester);
    targets.erase(nodeId);

    if (targets.empty()) {
        mem[idx] = val;
        cacheValid[idx] = true;
        EV_INFO << "[NODE " << nodeId << "] WRITE_REQ de Nœud " << requester << " sur case "
                << idx << " (valeur = " << val << "), aucune invalidation nécessaire\n";
        if (nodeId == 5) replicateNode5ToBackup(idx, val);

        DsmMessage *ack = new DsmMessage("WRITE_ACK");
        ack->setKind(MSG_WRITE_ACK);
        ack->setIndex(idx);
        ack->setValue(val);
        ack->setReqId(reqId);
        sendToPeer(requester, ack);
    } else {
        EV_INFO << "[NODE " << nodeId << "] WRITE_REQ de Nœud " << requester << " sur case "
                << idx << " (valeur = " << val << "), invalidation de " << formatNodeSet(targets) << "\n";
        PendingWriteAck pw;
        pw.index = idx;
        pw.value = val;
        pw.requesterId = requester;
        pw.reqId = reqId;
        pw.remainingAcks = targets;
        pendingWrites[reqId] = pw;

        for (int peer : targets) {
            DsmMessage *inv = new DsmMessage("INVALIDATE");
            inv->setKind(MSG_INVALIDATE);
            inv->setIndex(idx);
            inv->setReqId(reqId);
            sendToPeer(peer, inv);
        }
    }
    delete msg;
}

void DsmNode::onInvalidate(DsmMessage *msg) {
    int idx = msg->getIndex();
    int owner = msg->getSrcId();
    int reqId = msg->getReqId();

    const IntVector &batch = msg->getIndices();
    if (!batch.empty()) {
        for (int i : batch) cacheValid[i] = false;
        EV_INFO << "[NODE " << nodeId << "] INVALIDATE (lot de " << batch.size()
                << " cases) reçu du Nœud " << owner << " -> caches invalidés\n";
    } else {
        cacheValid[idx] = false;
        EV_INFO << "[NODE " << nodeId << "] INVALIDATE reçu pour case " << idx << " -> cache invalidé\n";
    }

    DsmMessage *ack = new DsmMessage("INV_ACK");
    ack->setKind(MSG_INV_ACK);
    ack->setIndex(idx);
    ack->setReqId(reqId);
    sendToPeer(owner, ack);
    delete msg;
}

void DsmNode::onInvAck(DsmMessage *msg) {
    int reqId = msg->getReqId();
    int peer = msg->getSrcId();

    auto itF = pendingFailoverAcks.find(reqId);
    if (itF != pendingFailoverAcks.end()) {
        itF->second.erase(peer);
        EV_INFO << "[NODE " << nodeId << "] INV_ACK (post-failover) du Nœud " << peer << "\n";
        if (itF->second.empty()) {
            pendingFailoverAcks.erase(itF);
            EV_INFO << "[NODE " << nodeId << "] Invalidation post-failover terminée : "
                    << "plus aucune copie obsolète des cases reprises.\n";
        }
        delete msg;
        return;
    }

    auto it = pendingWrites.find(reqId);
    if (it != pendingWrites.end()) {
        it->second.remainingAcks.erase(peer);
        if (it->second.remainingAcks.empty()) {
            int idx = it->second.index;
            int val = it->second.value;
            int requester = it->second.requesterId;

            mem[idx] = val;
            cacheValid[idx] = true;
            if (nodeId == 5) replicateNode5ToBackup(idx, val);

            EV_INFO << "[NODE " << nodeId << "] Tous les INV_ACK reçus pour case " << idx
                    << ", écriture de " << val << " effectuée.\n";

            if (requester == nodeId) {
                advanceScenarioOp(reqId, val);
            } else {
                DsmMessage *ack = new DsmMessage("WRITE_ACK");
                ack->setKind(MSG_WRITE_ACK);
                ack->setIndex(idx);
                ack->setValue(val);
                ack->setReqId(reqId);
                sendToPeer(requester, ack);
            }
            pendingWrites.erase(it);
        }
    }
    delete msg;
}

void DsmNode::onWriteAck(DsmMessage *msg) {
    int idx = msg->getIndex();
    int val = msg->getValue();
    int reqId = msg->getReqId();

    mem[idx] = val;
    cacheValid[idx] = true;
    EV_INFO << "[NODE " << nodeId << "] WRITE_ACK reçu pour case " << idx << " (valeur = " << val << ")\n";
    advanceScenarioOp(reqId, val);
    delete msg;
}

void DsmNode::onMigrate(DsmMessage *msg) {
    int idx = msg->getIndex();
    int val = msg->getValue();
    int reqId = msg->getReqId();

    isOwner[idx] = true;
    cacheValid[idx] = true;
    mem[idx] = val;
    knownOwner[idx] = nodeId;
    copyset[idx].clear();
    const IntVector &cs = msg->getCopyset();
    for (int p : cs) {
        if (p != nodeId) copyset[idx].insert(p);
    }

    EV_INFO << "[NODE " << nodeId << "] MIGRATE reçu : nouveau propriétaire de la case "
            << idx << " (valeur = " << val << ")\n";

    advanceScenarioOp(reqId, val);
    delete msg;
}

void DsmNode::onRedirect(DsmMessage *msg) {
    int idx = msg->getIndex();
    int newOwner = msg->getOwnerId();
    int reqId = msg->getReqId();
    bool forceReread = msg->getForceReread();

    knownOwner[idx] = newOwner;
    EV_INFO << "[NODE " << nodeId << "] REDIRECT reçu pour case " << idx
            << " -> nouveau propriétaire " << newOwner << "\n";

    DsmMessage *rReq = new DsmMessage("READ_REQ");
    rReq->setKind(MSG_READ_REQ);
    rReq->setIndex(idx);
    rReq->setReqId(reqId);
    rReq->setForceReread(forceReread);
    sendToPeer(newOwner, rReq);

    delete msg;
}

void DsmNode::onPing(DsmMessage *msg) {
    if (isCrashed) {
        delete msg;
        return;
    }
    DsmMessage *pong = new DsmMessage("PONG");
    pong->setKind(MSG_PONG);
    sendToServer(pong);
    delete msg;
}

void DsmNode::onReplSync(DsmMessage *msg) {
    int idx = msg->getIndex();
    int val = msg->getValue();
    backupReplica[idx] = val;
    EV_DETAIL << "[NODE " << nodeId << "] Réplication enregistrée pour case " << idx << " = " << val << "\n";
    delete msg;
}

void DsmNode::onFailoverTakeover(DsmMessage *msg) {
    const IntVector &idxs = msg->getIndices();
    for (int idx : idxs) {
        isOwner[idx] = true;
        cacheValid[idx] = true;
        knownOwner[idx] = nodeId;
        if (backupReplica.count(idx)) {
            mem[idx] = backupReplica[idx];
        }
    }
    EV_WARN << "[NODE " << nodeId << "] FAILOVER_TAKEOVER : prise en charge des cases 16..19 du Nœud 5.\n";

    for (int idx : idxs) copyset[idx].clear();

    int reqId = -(nextReqId++);
    std::set<int> targets;
    for (int p = 1; p <= numNodes; ++p) {
        if (p != nodeId && p != 5) targets.insert(p);
    }
    pendingFailoverAcks[reqId] = targets;
    for (int p : targets) {
        DsmMessage *inv = new DsmMessage("INVALIDATE");
        inv->setKind(MSG_INVALIDATE);
        inv->setReqId(reqId);
        inv->setIndices(idxs);
        sendToPeer(p, inv);
    }
    delete msg;
}

void DsmNode::advanceScenarioOp(int reqId, int lastReadVal) {
    auto it = pendingOps.find(reqId);
    if (it == pendingOps.end()) return;
    PendingOp &op = it->second;

    if (op.type == PendingOp::OP_SUM_0_22_TO_23) {
        if (op.writing) {
            EV_INFO << "[NODE " << nodeId << "] Opération d1 terminée : case 23 = "
                    << op.writeValue << "\n";
            pendingOps.erase(it);
            return;
        }

        if (op.step > 0) {
            op.runningSum += lastReadVal;
        }

        if (op.step < 23) {
            int nextIdx = op.step;
            op.step++;
            executeLocalOrRemoteRead(nextIdx, reqId, false);
        } else {
            op.writeValue = op.runningSum;
            op.writing = true;
            EV_INFO << "[NODE " << nodeId << "] Somme(0..22) = " << op.writeValue
                    << " -> écriture dans la case 23\n";
            executeLocalOrRemoteWrite(23, op.writeValue, reqId);
        }
    } else if (op.type == PendingOp::OP_READ_LOOP_20) {
        if (op.remainingReads > 0) {
            int lectureNum = K_migrate - op.remainingReads + 1;
            EV_INFO << "[NODE " << nodeId << "] Lecture #" << lectureNum << "/" << K_migrate
                    << " de la case 20 -> valeur = " << lastReadVal << "\n";
            op.remainingReads--;
            if (op.remainingReads > 0) {
                executeLocalOrRemoteRead(20, reqId, true);
            } else {
                pendingOps.erase(it);
            }
        }
    } else if (op.type == PendingOp::OP_SINGLE_READ) {
        EV_INFO << "[NODE " << nodeId << "] Lecture unique (1/1) de la case "
                << op.targetIndex << " -> valeur = " << lastReadVal << "\n";
        pendingOps.erase(it);
    } else {
        EV_INFO << "[NODE " << nodeId << "] Opération "
                << (op.type == PendingOp::OP_WRITE ? "d'écriture" : "de lecture")
                << " terminée sur case " << op.targetIndex << " (valeur = " << lastReadVal << ")\n";
        pendingOps.erase(it);
    }
}

void DsmNode::handleMessage(cMessage *msg) {
    if (msg == crashNode5Event) {
        isCrashed = true;
        EV_WARN << "[NODE " << nodeId << "] t=" << simTime() << "s : simulation d'une panne crash (muet).\n";
        return;
    }

    if (isCrashed) {
        delete msg;
        return;
    }

    if (msg == timerD1) {
        int reqId = createOp(PendingOp::OP_SUM_0_22_TO_23, 23, 0, false, false, 0);
        EV_INFO << "[NODE " << nodeId << "] d1=" << simTime()
                << "s : calcul de la somme des 23 premiers éléments (0..22) vers case 23.\n";
        advanceScenarioOp(reqId, 0);
        return;
    }

    if (msg == timerD2) {
        int reqId = createOp(PendingOp::OP_READ_LOOP_20, 20, 0, false, true, K_migrate);
        EV_INFO << "[NODE " << nodeId << "] d2=" << simTime()
                << "s : " << K_migrate << " lectures consécutives de la case 20 (K=" << K_migrate << ").\n";
        startRemoteRead(20, reqId, true, -1);
        return;
    }

    if (msg == timerD3) {
        int reqId = createOp(PendingOp::OP_SINGLE_READ, 20, 0, false, true, 1);
        EV_INFO << "[NODE " << nodeId << "] d3=" << simTime()
                << "s : lecture de la case 20 avec annuaire périmé (propriétaire supposé = 6).\n";
        startRemoteRead(20, reqId, true, 6);
        return;
    }

    if (msg == timerD5) {
        int reqId = createOp(PendingOp::OP_READ, 17);
        EV_INFO << "[NODE " << nodeId << "] d5=" << simTime()
                << "s : lecture de la case 17 (ancien propriétaire = Nœud 5 en panne).\n";
        executeLocalOrRemoteRead(17, reqId, false);
        return;
    }

    if (msg == timerD6) {
        int reqId = createOp(PendingOp::OP_READ, 17);
        EV_INFO << "[NODE " << nodeId << "] d5+2=" << simTime()
                << "s : lecture de la case 17 (cache valide ? " << (cacheValid[17] ? "oui" : "non") << ").\n";
        executeLocalOrRemoteRead(17, reqId, false);
        return;
    }

    if (msg == timerD7) {
        int reqId = createOp(PendingOp::OP_WRITE, 17, 999, true);
        EV_INFO << "[NODE " << nodeId << "] d5+4=" << simTime()
                << "s : écriture de 999 dans la case 17.\n";
        executeLocalOrRemoteWrite(17, 999, reqId);
        return;
    }

    if (msg == timerD8) {
        int reqId = createOp(PendingOp::OP_READ, 17);
        EV_INFO << "[NODE " << nodeId << "] d5+6=" << simTime()
                << "s : relecture de la case 17 (cache valide ? " << (cacheValid[17] ? "oui" : "non") << ").\n";
        executeLocalOrRemoteRead(17, reqId, false);
        return;
    }

    DsmMessage *dsm = check_and_cast<DsmMessage *>(msg);
    switch (dsm->getKind()) {
        case MSG_DIR_REPLY:
            onDirReply(dsm);
            break;
        case MSG_READ_REQ:
            onReadReq(dsm);
            break;
        case MSG_READ_REP:
            onReadRep(dsm);
            break;
        case MSG_WRITE_REQ:
            onWriteReq(dsm);
            break;
        case MSG_WRITE_ACK:
            onWriteAck(dsm);
            break;
        case MSG_INVALIDATE:
            onInvalidate(dsm);
            break;
        case MSG_INV_ACK:
            onInvAck(dsm);
            break;
        case MSG_MIGRATE:
            onMigrate(dsm);
            break;
        case MSG_REDIRECT:
            onRedirect(dsm);
            break;
        case MSG_PING:
            onPing(dsm);
            break;
        case MSG_REPL_SYNC:
            onReplSync(dsm);
            break;
        case MSG_FAILOVER_TAKEOVER:
            onFailoverTakeover(dsm);
            break;
        default:
            delete dsm;
            break;
    }
}

void DsmNode::finish() {
    EV_INFO << "[NODE " << nodeId << "] Fin de simulation (crashed=" << (isCrashed ? "true" : "false") << ").\n";
}

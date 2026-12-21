#ifndef __DSMNODE_H
#define __DSMNODE_H

#include <omnetpp.h>
#include <vector>
#include <set>
#include <map>
#include "dsm_messages_m.h"

using namespace omnetpp;

struct PendingOp {
    enum Type { OP_READ, OP_WRITE, OP_SUM_0_22_TO_23, OP_READ_LOOP_20, OP_SINGLE_READ };
    Type type;
    int targetIndex;
    int writeValue;
    bool forceReread;
    int step;
    int runningSum;
    int remainingReads;
    int knownStaleOwner; // Pour forcer la redirection à d3
    bool writing = false; // true quand l'opération est en phase d'écriture (ex: somme -> case 23)
};

struct PendingWriteAck {
    int index;
    int value;
    int requesterId;
    int reqId;
    std::set<int> remainingAcks;
};

class DsmNode : public cSimpleModule {
  private:
    int nodeId;
    int numNodes;
    int memSize;
    int K_migrate;
    int backupNodeId;
    simtime_t d1;
    simtime_t d2;
    simtime_t d3;
    simtime_t d4;
    simtime_t d5; // début de la phase de vérification du masquage de panne

    // Structures locales exigées (attributs de classe, jamais globales)
    std::vector<int> mem;
    std::vector<bool> isOwner;
    std::vector<bool> cacheValid;
    std::vector<int> knownOwner;
    std::vector<std::set<int>> copyset;
    std::vector<int> accessCount;
    std::vector<int> lastRequester;

    // Réplication des cases du nœud 5 sur le nœud de secours
    std::map<int, int> backupReplica;

    int nextReqId = 1;
    std::map<int, PendingOp> pendingOps;
    std::map<int, PendingWriteAck> pendingWrites;
    std::map<int, int> peerOutGateIdx;

    // Invalidation globale après failover : reqId -> nœuds dont l'INV_ACK est attendu
    std::map<int, std::set<int>> pendingFailoverAcks;

    cMessage *timerD1 = nullptr;
    cMessage *timerD2 = nullptr;
    cMessage *timerD3 = nullptr;
    cMessage *timerD5 = nullptr; // nœud 1 : lecture de la case 17 après failover
    cMessage *timerD6 = nullptr; // nœud 4 : lecture de la case 17 après failover
    cMessage *timerD7 = nullptr; // nœud 1 : écriture de la case 17 (invalide la copie du nœud 4)
    cMessage *timerD8 = nullptr; // nœud 4 : relecture de la case 17
    cMessage *crashNode5Event = nullptr;
    bool isCrashed = false;

    int createOp(PendingOp::Type type, int targetIndex, int writeValue = 0,
                 bool writing = false, bool forceReread = false, int remainingReads = 0);
    void resetConsecutiveCounter(int idx);
    void sendToServer(DsmMessage *msg);
    void sendToPeer(int peerId, DsmMessage *msg);
    void replicateNode5ToBackup(int idx, int val);

    void startRemoteRead(int idx, int reqId, bool forceReread, int overrideOwner = -1);
    void startRemoteWrite(int idx, int val, int reqId);
    void executeLocalOrRemoteRead(int idx, int reqId, bool forceReread);
    void executeLocalOrRemoteWrite(int idx, int val, int reqId);

    void onDirReply(DsmMessage *msg);
    void onReadReq(DsmMessage *msg);
    void onReadRep(DsmMessage *msg);
    void onWriteReq(DsmMessage *msg);
    void onWriteAck(DsmMessage *msg);
    void onInvalidate(DsmMessage *msg);
    void onInvAck(DsmMessage *msg);
    void onMigrate(DsmMessage *msg);
    void onRedirect(DsmMessage *msg);
    void onPing(DsmMessage *msg);
    void onReplSync(DsmMessage *msg);
    void onFailoverTakeover(DsmMessage *msg);

    void advanceScenarioOp(int reqId, int lastReadVal);

  protected:
    virtual void initialize() override;
    virtual void handleMessage(cMessage *msg) override;
    virtual void finish() override;

  public:
    virtual ~DsmNode();
};

#endif /* __DSMNODE_H */

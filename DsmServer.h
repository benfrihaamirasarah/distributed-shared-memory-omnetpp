
#ifndef DSMSERVER_H_
#define DSMSERVER_H_

#include <omnetpp.h>
#include <vector>
#include <set>
#include <map>
#include "dsm_messages_m.h"

using namespace omnetpp;

class DsmServer : public cSimpleModule {
  private:
    int numNodes;
    int memSize;
    int backupNodeId;
    simtime_t d4;
    simtime_t pingInterval;
    simtime_t pingTimeout;

    // Attributs d'état (pas de variables globales)
    std::vector<int> ownerDir;       // ownerDir[idx] -> ownerId (1..6)
    std::set<int> aliveNodes;        // Nœuds actifs
    std::map<int, simtime_t> pendingPingSentAt; // nodeId -> instant du PING en attente
    bool node5Failed;
    bool failoverDone;

    cMessage *startPingTimer = nullptr;
    cMessage *pingTickTimer = nullptr;
    cMessage *timeoutCheckTimer = nullptr;

    // Mapping nodeId -> index de gate out[]
    std::map<int, int> nodeOutGateIdx;

    void sendToNode(int targetNodeId, DsmMessage *msg);
    void handleDirQuery(DsmMessage *msg);
    void handleDirUpdate(DsmMessage *msg);
    void handlePong(DsmMessage *msg);
    void performFailoverNode5();

  protected:
    virtual void initialize() override;
    virtual void handleMessage(cMessage *msg) override;
    virtual void finish() override;

  public:
    virtual ~DsmServer();
};

#endif /* DSMSERVER_H_ */

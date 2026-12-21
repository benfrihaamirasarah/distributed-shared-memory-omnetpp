simple DsmServer
{
    parameters:
        int numNodes = default(6);
        int memSize = default(24);
        int backupNodeId = default(6);
        double d4 @unit(s) = default(40s);
        double pingInterval @unit(s) = default(2s);
        double pingTimeout @unit(s) = default(1s);
    gates:
        input in[];
        output out[];
}

simple DsmNode
{
    parameters:
        int nodeId;
        int numNodes = default(6);
        int memSize = default(24);
        int K_migrate = default(5);
        int backupNodeId = default(6);
        double d1 @unit(s) = default(10s);
        double d2 @unit(s) = default(20s);
        double d3 @unit(s) = default(30s);
        double d4 @unit(s) = default(40s);
        double d5 @unit(s) = default(45s);

    gates:
        input fromServer;
        output toServer;
        input peerIn[];
        output peerOut[];
}

network DsmMeshNetwork
{
    parameters:
        int numNodes = default(6);
    submodules:
        server: DsmServer {
            numNodes = parent.numNodes;
            @display("p=320,60;i=device/server");
        }
        node[numNodes]: DsmNode {
            nodeId = index + 1;
            numNodes = parent.numNodes;
            @display("p=90+index*95,250;i=device/pc");
        }
    connections allowunconnected:
        // Connexions Nœuds <-> Serveur (léger délai de 10ms pour la lisibilité des traces)
        for i=0..numNodes-1 {
            node[i].toServer --> {  delay = 10ms; } --> server.in++;
            server.out++ --> {  delay = 10ms; } --> node[i].fromServer;
        }

        // Maillage complet entre les 6 nœuds
        for i=0..numNodes-1, for j=0..numNodes-1 {
            node[i].peerOut++ --> {  delay = 10ms; } --> node[j].peerIn++ if i != j;
        }
}

cplusplus {{
#include <vector>
typedef std::vector<int> IntVector;
}}

class IntVector {
    @existingClass;
}

enum DsmMsgKind {
    MSG_DIR_QUERY = 1;
    MSG_DIR_REPLY = 2;
    MSG_READ_REQ = 3;
    MSG_READ_REP = 4;
    MSG_WRITE_REQ = 5;
    MSG_WRITE_ACK = 6;
    MSG_INVALIDATE = 7;
    MSG_INV_ACK = 8;
    MSG_MIGRATE = 9;
    MSG_DIR_UPDATE = 10;
    MSG_REDIRECT = 11;
    MSG_PING = 12;
    MSG_PONG = 13;
    MSG_REPL_SYNC = 14;
    MSG_FAILOVER_TAKEOVER = 15;
}

message DsmMessage {
    int kind @enum(DsmMsgKind);
    int srcId;          // 1..6 : noeud / 0 : serveur
    int destId;         
    int index;          // Indice de case (0..23) ou -1 si global/plage
    int value;          // Valeur lue/ecrite/repliquee
    int ownerId;        // Proprietaire indiqué / nouveau propriétaire
    int reqId;          // Identifiant de requête pour corrélation
    bool forceReread;   // Utilisé à d2 pour forcer la relecture K fois
    IntVector copyset;  // Copyset transmis lors d'une migration
    IntVector indices;  // Liste d'indices (ex: réplication / failover du nœud 5)
    IntVector values;   // Valeurs associées à indices
}
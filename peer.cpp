#include <stdlib.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <string.h>
#include <netdb.h>
#include <unistd.h>
#include <string>
#include <iostream>
#include <filesystem>
#include <arpa/inet.h> //for htonl() and inet_ntop()
#include <fstream>

#define BUF_SIZE 1200

//  Used/modified From previous program
int lookup_and_connect( const char *host, const char *service );
int sendall(int s, char *buf, int *len);
int recvall(int s, char *buf, int *len);

//  For user commands
void regJoin(int s, char *buf, uint32_t peerID); //called via JOIN, send, no rec
void regPublish(int s, char *buf); //called via PUBLISH, send, no rec
bool regSearch(int s, char *buf, std::string fileName, char *peerOut); //called via SEARCH, send, rec. Returns true if file is found
void regFetch(int s, char *buf, std::string fileName, char *peerOut); //called via FETCH, sends, recv, makes file


int main(int argc, char *argv[]) {
    if(argc != 4) {
        std::cerr << "Please use: " << argv[0] << " <registry_host> <registry_port> <peer_id>" << std::endl;
        return 1;
    }

    const char* regHost = argv[1];
    const char* regPort = argv[2];
    uint32_t peerID = htonl(std::stoul(argv[3])); //string to long -> host to network byte order

    char buf[BUF_SIZE];
    char peerInfoBuf[10]; //for keeping the results of SEARCH as per assignment suggestions
    int s;

    if ( ( s = lookup_and_connect( regHost , regPort )) < 0 ) {
        exit( 1 );
    }

    std::string command;
    bool running = true;
	while (running) { //EXIT sets running to false

        command = "";
		std::cout << "Enter a command: ";
		std::cin >> command;
        
	    if (command == "JOIN") { 
           regJoin( s , buf , peerID ); 
        } 

        else if (command == "SEARCH") {
            std::cout << "Enter file name: ";
            std::cin >> command; //reuses command string
            regSearch( s , buf , command, peerInfoBuf);
        } 

        else if (command == "PUBLISH") { 
            regPublish(s, buf); 
        } 

        else if (command == "FETCH") {
            std::cout << "Enter a file name: ";
            std::cin >> command;
            regFetch(s, buf, command, peerInfoBuf);
        }

        else if (command == "EXIT") { 
            close(s); 
            running = false; //allows program to end
        } 

        //catch all for unexpected input
        else { std::cout << "Enter \"JOIN\", \"SEARCH\", \"PUBLISH\", \"FETCH\" or \"EXIT\"\n"; }
	}
} 


  
//******************************************//
// regJoin                                  //
//   action byte 0 + 4B peer id (uint32_t)  //
//------------------------------------------//
void regJoin(int s, char *buf, uint32_t peerID) {
    char actionByte = 0;
    int peerIDSize = 4;
    int peerIDLoc = 1;
    memcpy(&buf[0], &actionByte, sizeof(actionByte));
    memcpy(&buf[peerIDLoc], &peerID, peerIDSize);
    
    int length = 5;
    if(sendall( s , buf , &length) == -1 ) {
        std::cerr << "join sendall error, only sent " << length << " bytes";
        close ( s );
        exit ( 1 );
    }
}



//*******************************************************************//
// regPublish                                                        //
//     action byte 1 + 4B count (uint32_t) + filenames (1200B max)   //
//-------------------------------------------------------------------//
void regPublish(int s, char *buf) {
    char actionByte = 1;
    memcpy(&buf[0], &actionByte, sizeof(actionByte));
    
    uint32_t count = 0;
    int totalBytesSent = 5; //1 byte from action byte, 4 bytes from Count. Leaves 1196 bytes for file names
    
    std::string entry;
    std::string fileName;

    //Adds file names to buffer while iterating counter, exits if 1200 bytes is reached, then inserts count
    for (const auto &entry : std::filesystem::directory_iterator("SharedFiles")) {
        if(entry.is_regular_file()) {
            fileName = entry.path().filename().string();
            if((totalBytesSent + (fileName.length()+1)) > BUF_SIZE) { break; } //exits before count is updated and the file name is added
	    
            memcpy(&buf[totalBytesSent], fileName.c_str(), fileName.length() + 1); // + 1 for null terminator
            totalBytesSent += (fileName.length()+1);
            count++; //count the file names
        }
    }
    count = htonl(count); //byte order
    int countSize = 4;
    int countLoc = 1;
    memcpy(&buf[countLoc], &count, countSize);

    if(sendall( s , buf , &totalBytesSent) == -1) {
        std::cerr << "publish sendall error, only sent " << totalBytesSent << " bytes";
        close ( s );
        exit ( 1 );
    }
}



//**************************************************************//
// regSearch                                                    //
//     action byte 2 + x num Bytes fileName                     //
//     gets back 4B peer id | 4B peer addr | 2B peer port num   //
//--------------------------------------------------------------//
bool regSearch(int s, char *buf, std::string fileName, char *peerOut) {
    char actionByte = 2;
    memcpy(&buf[0], &actionByte, sizeof(actionByte));
    memcpy(&buf[1], fileName.c_str(), fileName.length() + 1); //+1 for null at the end of the c_str()
    int length = fileName.length() + 2; //+ 1 for null, + 1 for actionByte

    if(sendall( s , buf , &length ) == -1) {
        std::cerr << "search sendall error, only sent " << length << " bytes";
        close ( s );
        exit ( 1 );
    }

    length = 10; //10 bytes from reg
    if(recvall( s , buf , &length ) == -1 ) {
        std::cerr << "search recv error, only got " << length << " bytes";
        close ( s );
        exit ( 1 );
    }

    //  4B peerID  |  4B peer IPv4 IP Address  |  2B peer Port Number
    uint32_t peerID; //1st - 4th byte
    int peerIDLoc = 0;
    int peerIDSize = 4;

    uint16_t portNum; //9th - 10th byte
    int portNumLoc = 8;
    int portNumSize = 2;

    memcpy( &peerID , &buf[peerIDLoc] , peerIDSize );
    memcpy( &portNum , &buf[portNumLoc] , portNumSize );
    peerID = ntohl(peerID);
    portNum = ntohs(portNum); //ntohs because its 2 bytes

    memcpy( peerOut , &buf[0] , 10); //for returning the peerInfo for use later (recommended in assignment)
    //will be changed depending on next assignment needs (like return each individual rather than entire buffer)

    
    if(peerID == 0 && portNum == 0) { //all return 0 if file not found
        bool allZero = true;
        for(int i = 0; i < 4; ++i) { //checks bytes where the IP is if they are 0
            if(buf[4+i] != 0) {
                allZero = false;
                break;
            }
        }
        if(allZero) {
            std::cout << "File not indexed by registry" << std::endl;
            return false;
        }
        
    } else {
        char ipStr[INET_ADDRSTRLEN];
        if(inet_ntop(AF_INET, buf + 4 , ipStr, sizeof(ipStr)) == NULL) {
            std::cerr << "inet_ntop error";
            close ( s );
            exit ( 1 );
        } else {
            std::cout << "File found at" << std::endl 
                      << "Peer " << peerID << std::endl 
                      << ipStr << ":" << portNum << std::endl;
                      return true;
        }   
    }
    return true;
}



//**************************************************************//
// regFetch                                                     //
//     action byte 3 + fileName                                 //
//     gets back 1B response | x Bytes file data                //
//--------------------------------------------------------------//
void regFetch(int s, char *buf, std::string fileName, char *peerOut) {    
    
    if(!regSearch(s, buf, fileName, peerOut)) return;
    //Exits if file not found by search

    int peer_sock;
    char peerIP[INET_ADDRSTRLEN];
    if(inet_ntop(AF_INET, peerOut + 4 , peerIP, sizeof(peerIP)) == NULL) {
        std::cerr << "inet_ntop error";
        close ( s );
        exit ( 1 );
    }

    uint16_t peerPort; //stored in the 9th - 10th byte of buf
    int portNumLoc = 8; //buf[8] for 9th byte
    int portNumSize = 2; //9th and 10th
    memcpy( &peerPort , &buf[portNumLoc] , portNumSize );
    peerPort = ntohs(peerPort);

    if ( ( peer_sock = lookup_and_connect( peerIP , std::to_string(peerPort).c_str() )) < 0 ) {
        exit( 1 );
    }

    char actionByte = 3;
    memcpy(&buf[0], &actionByte, sizeof(actionByte));
    memcpy(&buf[1], fileName.c_str(), fileName.length() + 1); //+1 for null at the end of the c_str()
    int length = fileName.length() + 2; //+ 1 for null, + 1 for actionByte

    if(sendall( peer_sock , buf , &length ) == -1) {
        std::cerr << "search sendall error, only sent " << length << " bytes";
        close ( peer_sock );
        close ( s );
        exit ( 1 );
    }

    std::ofstream outFile (fileName, std::ios::binary);

    length = BUF_SIZE;
    if (recvall ( peer_sock , buf , &length ) == -1 ) {
        std::cerr << "Fetch recv error";
        close ( peer_sock );
        close ( s );
        outFile.close();
        exit ( 1 );
    }

    if(buf[0] != 0) {
        std::cout << "Peer sent no information" << std::endl;
        outFile.close();
        close ( peer_sock );
        close ( s );
        exit ( 1 );
    }    

    outFile.write(&buf[1], length-1); //writes buffer after first byte to file

    while( length == BUF_SIZE ) { //length drops below 1200 (size of buffer) once no more file is sent
        if (recvall ( peer_sock , buf, &length) == -1) {
            std::cerr << "Fetch recv error";
            outFile.close();
            close ( peer_sock );
            close ( s );
            exit( 1 );
        }
        outFile.write(&buf[0], length);
    }
    outFile.close();
    close( peer_sock );
}

//******************************//
// recvall used from program 1  //
//------------------------------//
int recvall(int s, char *buf, int *len) {
    int total = 0;                 // how many bytes we've received
    int bytesleft = *len;          // how many we have left to receive
    int n;	                   // used to store recv return value (how many bytes were ACTUALLY received)

    while(total < *len) {
        n = recv(s, buf+total, bytesleft, 0);
        if (n == -1) { break; }
        total += n;
        bytesleft -= n;
		if(n==0) {break;}
    }
	*len = total;

    return n == - 1 ? -1 : 0;
}



//**********************************//
// sendall modified from program 1  //
//----------------------------------//
int sendall(int s, char *buf, int *len) {
    int total = 0;        // how many bytes we've sent
    int bytesleft = *len; // how many we have left to send
    int n;

    while(total < *len) {
        n = send(s, buf+total, bytesleft, 0);
        if (n == -1) { break; }
        total += n;
        bytesleft -= n;
    }

    *len = total; // return number actually sent here

    return n == - 1 ? -1 : 0; // return -1 on failure, 0 on success
}



//****************************************//
//  lookup_and_connect                    //
//    used from client_start file given   //
//----------------------------------------//
int lookup_and_connect( const char *host, const char *service ) {
	struct addrinfo hints;
	struct addrinfo *rp, *result;
	int s;

	/* Translate host name into peer's IP address */
	memset( &hints, 0, sizeof( hints ) );
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = 0;
	hints.ai_protocol = 0;

	if ( ( s = getaddrinfo( host, service, &hints, &result ) ) != 0 ) {
		fprintf( stderr, "stream-talk-client: getaddrinfo: %s\n", gai_strerror( s ) );
		return -1;
	}

	/* Iterate through the address list and try to connect */
	for ( rp = result; rp != NULL; rp = rp->ai_next ) {
		if ( ( s = socket( rp->ai_family, rp->ai_socktype, rp->ai_protocol ) ) == -1 ) {
			continue;
		}

		if ( connect( s, rp->ai_addr, rp->ai_addrlen ) != -1 ) {
			break;
		}

		close( s );
	}
	if ( rp == NULL ) {
		perror( "stream-talk-client: connect" );
		return -1;
	}
	freeaddrinfo( result );

	return s;
}

#include <stdio.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/types.h>
#include <netdb.h>
#include <iostream>
#include <cstring>
#include <vector>
#include <string>
#include <arpa/inet.h> //for inet_ntop
#include <memory>
#include <unordered_map>
#include <netinet/in.h> //for sockaddr_in

#define MAX_LINE 256
#define MAX_PENDING 5
#define BUF_SIZE 1005

struct Peer {
	size_t socketDescriptor;
	uint32_t id;
    std::vector<std::string> fileList;
	struct sockaddr_in address;
    uint32_t readPos;
    uint32_t writePos;
    char buf[BUF_SIZE];
};

int bind_and_listen( const char *service );
int find_max_fd(const fd_set *fs);

int sendall(int s, char *buf, int *len);

void join(char *buf, std::unordered_map<int, Peer> &peerList, int socket);

void publish(char *buf, std::unordered_map<int, Peer> &peerList, std::unordered_map<std::string, int> &fileList, uint32_t fileSize, int socket);

void search(char *buf, std::unordered_map<int, Peer> &peerList, std::unordered_map<std::string, int> &fileList, int length, int socket, bool &cleanup);

int main(int argc, char ** argv){
	if(argc != 2) {
		std::cerr << "Enter a port number";
		return 1;
	}
	
	std::unordered_map<int, Peer> peerList;
    std::unordered_map<std::string, int> fileList; //stores files and a vector of socket numbers for fast lookup

	fd_set all_sockets;
	FD_ZERO(&all_sockets);
	fd_set call_set;
	FD_ZERO(&call_set);

	int listen_socket = bind_and_listen(argv[1]);
	FD_SET(listen_socket, &all_sockets);

	int max_socket = listen_socket;
	char buf[BUF_SIZE];
	while(1) {
		call_set = all_sockets;
		int num_s = select(max_socket+1, &call_set, NULL, NULL, NULL);
		if( num_s < 0 ){
			perror("ERROR in select() call");
			return -1;
		}
		// Check each potential socket.
		// Skip standard IN/OUT/ERROR -> start at 3.
		for( int s = 3; s <= max_socket; ++s ){
			if( !FD_ISSET(s, &call_set) )
				continue;

			// A new connection is ready
			if( s == listen_socket ){
				//new socket
				int new_s = accept(listen_socket, NULL, NULL);
				peerList[new_s] = Peer{(size_t)new_s};
				struct sockaddr_in addr;
				socklen_t len = sizeof(addr);
				int ret = getpeername(new_s, (struct sockaddr*)&addr, &len);
				if(ret == -1) {
					std::cerr << "getpeername failed for peer on socket: " << new_s << std::endl;
					close(new_s);
					continue;
				}
				peerList[new_s].address = addr;
				FD_SET(new_s, &all_sockets);
				max_socket = find_max_fd(&all_sockets);
				std::cout << "Socket " << new_s << " connected" << std::endl;
			}

			
			// A connected socket is ready
			else{
                //closes and deletes socket info, made to reduce clutter
                auto closeSocket = [&](){ 
                    close(s);
                    //Cleans all files from a closed peer from the fileList hashmap
                    for(std::string fileName : peerList[s].fileList) fileList.erase(fileName);
                    //Deletes peer info from the peerList hashmap
                    int num = peerList.erase(s);
                    //Error check if, for whatever reason, the hashmap can't find that peer
                    if(num <= 0) std::cout << "Peer on socket " << s << " not found" << std::endl;
                    FD_CLR(s, &all_sockets);
                    max_socket = find_max_fd(&all_sockets);
                    std::cout << "Socket " << s << " closed" << std::endl;
                };

                int length = recv(s, buf, sizeof(buf), 0);
				if(length <= 0) {
					if (length == 0) {
						closeSocket();
					}
                    else if (length < 0) continue;
				} 
                else {
					if(buf[0] == 0) { //Join
						//Account for partial sends
                        while(length < 5) {
                            int newLength = recv(s, buf+length, sizeof(buf)-length, 0);
                            //if peer closed
                            if(newLength == 0) {
                                closeSocket();
                                break;
                            }
                            else if(newLength < 0) {
                                std::cerr << "recv error in JOIN for socket " << s << std::endl;
                                closeSocket();
                                break;
                            }
                            length += newLength;
                        }
					 	join(buf, peerList, s);
					}
					else if(buf[0] == 1) { //Publish
                        //Account for partial sends
                        while(length < 5) { //need at least 5 to get the count of file names
                            int newLength = recv(s, buf+length, sizeof(buf)-length, 0);
                            //if peer closed mid send
                            if(newLength == 0) {
                                closeSocket();
                                break;
                            }
                            if(newLength < 0){
                                std::cerr << "recv error in PUBLISH for socket " << s << std::endl;
                                closeSocket();
                                break;
                            }
                            length += newLength;
                        }

                        uint32_t fileCount;
                        uint32_t tempCount;
                        int countLoc = 1;
                        int countSize = 4;
                        memcpy(&fileCount, buf + countLoc, countSize);
                        fileCount = ntohl(fileCount);
                        tempCount = fileCount;
                        int start = 5; //start searching after count

                        // Scan through the buffer/what has been recv from peer so far, count number of \0,
                        // compare to expected number of file names
                        while(1) {
                            if(length >= BUF_SIZE) {
                                std::cerr << "Buffer overflow in PUBLISH recv" << std::endl;
                                closeSocket();
                                break;
                            }

                            //scan and check buffer
                            for(int i = start; i < length; i++) if(buf[i] == '\0') tempCount --;

                            //new starting point is where it left off, to not recheck data
                            start = length;

                            //expected number of file names has been reached
                            if(tempCount <= 0) break;

                            //if expected num hasnt been reached yet, keep accepting info
                            int temp = recv(s, buf+length, sizeof(buf)-length, 0);
                            if(length == 0) {
                                closeSocket();
                                break;
                            }
                            else if(length < 0) {
                                std::cerr << "recv error in PUBLISH for socket " << s << std::endl;
                                closeSocket();
                                break;
                            }

                            //new end point for searching
                            length += temp;
                        }
						publish(buf, peerList, fileList, fileCount, s);
					}
					else if(buf[0] == 2) { //Search
                        //Account for partial sends
                        //almost identical to publish, but only looking for 1 null terminator
                        int start = 1; //File name starts at buf[1]
                        int end = length;
                        bool found = false;
                        while(1) {
                            if(length >= BUF_SIZE) {
                                std::cerr << "Buffer overflow in SEARCH recv" << std::endl;
                                closeSocket();
                                break;
                            }

                            for(int i = start; i < end; i++) {
                                if(buf[i] == '\0') {
                                    length = i + 1;
                                    found = true;
                                    break;
                                }
                            }
                            if(found) break;
                            int temp = recv(s, buf + length, sizeof(buf)-length-1, 0);
                            if(temp == 0) {
                                closeSocket();
                                break;
                            }
                            else if (temp < 0) {
                                std::cerr << "recv error in SEARCH for socket " << s << std::endl;
                                closeSocket();
                                
                                break;
                            }
                            start = length;
                            length += temp;
                            end = length;
                        }

                        bool cleanup = false;
						search(buf, peerList, fileList, length, s, cleanup);

                        //For if the send messes up, no access to some of the variables
                        //inside the function, so its done out here
                        if(cleanup) closeSocket(); 
                    }
				}
				 std::cout << std::endl;
			}
		}
	}
}

void join(char *buf, std::unordered_map<int, Peer>& peerList, int socket) {
	uint32_t id;
	int peerIDLoc = 1;
	memcpy(&id, buf + peerIDLoc, sizeof(id));
	peerList[socket].id = id;
	std::cout << "TEST] JOIN " << ntohl(id);
}

void publish(char *buf, std::unordered_map<int, Peer> &peerList, std::unordered_map<std::string, int> &fileList, uint32_t fileCount, int socket) {
    std::cout << "TEST] PUBLISH " << fileCount;
    int pos = 5; //5th byte is where file names start
    for(int i = 0; i < (int)fileCount; i++) {
        int maxFileNameSize = std::min(100, (BUF_SIZE - pos)); //as to not look out of bounds
        size_t fileNameLen = strnlen(buf + pos, maxFileNameSize);
        std::string fileName(buf + pos, fileNameLen);
        pos += fileNameLen + 1; //old start + file length + null terminator

        peerList[socket].fileList.push_back(fileName);
        fileList[fileName] = socket;

        std::cout << " " << fileName;
    }
}

void search(char *buf, std::unordered_map<int, Peer> &peerList, std::unordered_map<std::string, int> &fileList, int length, int s, bool &cleanup) {
    std::string fileName(buf+1, length-2); // first byte to byte before last received (null terminator)
    
    //Var for sending, default to all 0's
    uint32_t peerId = 0;
    int idSize = 4;
    uint32_t ipAddr = 0;
    int ipAddrSize = 4;
    uint16_t portNum = 0;
    int portNumSize = 2;

    std::cout << "TEST] SEARCH " << fileName;

    if(fileList.find(fileName) != fileList.end()) { //if it exists
        int socket = fileList[fileName];
        peerId = peerList[socket].id;
        ipAddr = peerList[socket].address.sin_addr.s_addr;
        portNum = peerList[socket].address.sin_port;
    }

    //If not found, is just all 0's
    memcpy(buf, &peerId, idSize);
    memcpy(buf+idSize, &ipAddr, ipAddrSize);
    memcpy(buf+idSize+ipAddrSize, &portNum, portNumSize);
    
    length = idSize + ipAddrSize + portNumSize;
    if(sendall( s , buf , &length ) == -1) {
        std::cerr << "search sendall error, only sent " << length << " bytes";
        cleanup = true; //can't call the cleanup function in here without passing a bunch of extra variables in
    }

    char ipStr[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, buf + 4 , ipStr, sizeof(ipStr));
    std::cout << " " << ntohl(peerId) << " " << ipStr << ":" << ntohs(portNum);
}


int find_max_fd(const fd_set *fs) {
	int ret = 0;
	for(int i = FD_SETSIZE-1; i>=0 && ret==0; --i){
		if( FD_ISSET(i, fs) ){
			ret = i;
		}
	}
	return ret;
}

int bind_and_listen( const char *service ) {
	struct addrinfo hints;
	struct addrinfo *rp, *result;
	int s;

	/* Build address data structure */
	memset( &hints, 0, sizeof( struct addrinfo ) );
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = AI_PASSIVE;
	hints.ai_protocol = 0;

	/* Get local address info */
	if ( ( s = getaddrinfo( NULL, service, &hints, &result ) ) != 0 ) {
		fprintf( stderr, "stream-talk-server: getaddrinfo: %s\n", gai_strerror( s ) );
		return -1;
	}

	/* Iterate through the address list and try to perform passive open */
	for ( rp = result; rp != NULL; rp = rp->ai_next ) {
		if ( ( s = socket( rp->ai_family, rp->ai_socktype, rp->ai_protocol ) ) == -1 ) {
			continue;
		}

		if ( !bind( s, rp->ai_addr, rp->ai_addrlen ) ) {
			break;
		}

		close( s );
	}
	if ( rp == NULL ) {
		perror( "stream-talk-server: bind" );
		return -1;
	}
	if ( listen( s, MAX_PENDING ) == -1 ) {
		perror( "stream-talk-server: listen" );
		close( s );
		return -1;
	}
	freeaddrinfo( result );

	return s;
}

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

    *len = total; // edits len to total bytes sent

    return n == - 1 ? -1 : 0; // return -1 on failure, 0 on success
}

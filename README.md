# Y0Data Worker

A Spring Boot worker application that connects to the main Y0Data backend via TCP.

## Technologies Used

- Java 17
- Spring Boot 3.2.1
- TCP Socket Communication
- Jackson for JSON processing
- Lombok

## Features

- **TCP Client**: Connects to the main server via TCP socket
- **Auto-reconnect**: Automatically reconnects if connection is lost
- **Message Processing**: Handles tasks sent from the main server
- **JSON Communication**: Uses JSON for message serialization

## Configuration

Edit `src/main/resources/application.properties`:

```properties
# TCP Server Connection
tcp.server.host=localhost
tcp.server.port=5000
```

## Build and Run

### Prerequisites
- Java 17 or higher
- Maven 3.6+

### Build
```bash
cd worker
mvn clean install
```

### Run
```bash
mvn spring-boot:run
```

Or run the JAR:
```bash
java -jar target/y0data-worker-1.0.0.jar
```

## Message Protocol

The worker communicates with the main server using JSON messages:

### Message Format
```json
{
  "type": "MESSAGE_TYPE",
  "data": {
    "key": "value"
  },
  "timestamp": 1234567890
}
```

### Message Types

**From Worker to Server:**
- `WORKER_CONNECTED` - Sent when worker connects
- `WORKER_DISCONNECTED` - Sent when worker disconnects
- `PONG` - Response to PING
- `TASK_COMPLETE` - Task completion notification

**From Server to Worker:**
- `CONNECTED` - Server accepts connection
- `PING` - Heartbeat check
- `TASK` - Task to process

## Architecture

```
Main Server (Port 3000 - REST API)
    ↓
TCP Server (Port 5000)
    ↓
Worker (TCP Client)
```

The worker connects to the TCP server running on the main backend and receives tasks to process.

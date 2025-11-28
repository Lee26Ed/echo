# A WebSockets Echo Server

this small echo server is used to show the basic setup and functionality of webSockets.

## Getting Started

clone the repo with

```bash
git clone https://github.com/Lee26Ed/echo.git
cd echo
```

Run the server with

```bash
make run/web
```

and go to localhost:4000 on your web browser

## How To use

click the connect button to setup the webSocket connection to the server.
the 'start sending (client pings)' and 'Stop Sending' buttons are to test out the ping/pong dead connections. even if the client doesn't send a pong manually, the web browser sends one as a keep alive heartbeat.

input a message and click the 'Upper' button and the server replies with the uppercase message you sent.
input a message and click the 'Reverse' button and the server replies with the reverse characters of the message you sent.
click the 'Send JSON' button and the client sends 4 commands to add, subtract, multiply, and divide in JSON format. The server response with the result in JSON format too.

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const smtpServer = require('smtp-server').Server;
const { parse } = require('mailparser');
const { v4: uuidv4 } = require('uuid');

const app = express();
const serverHttp = http.createServer(app);
const io = new Server(serverHttp, { cors: { origin: '*' } });

// In-memory inbox storage
let inbox = [];
const inboxCleanupInterval = 10 * 60 * 1000; // 10 minutes

// Function to clean up inbox
function cleanInbox() {
  const now = Date.now();
  inbox = inbox.filter(email => now - email.timestamp < inboxCleanupInterval);
}

// Set up interval to clean inbox every 10 minutes
setInterval(cleanInbox, inboxCleanupInterval);

// SMTP server configuration
const smtpServerInstance = new smtpServer({
  disabled: false,
  hostname: 'localhost',
  port: 25,
  secure: false,
  logger: true,
  onMailbox: async (session, callback) => {
    const stream = session.stream();
    const parser = parse();
    const buffers = [];

    stream.on('data', (chunk) => {
      buffers.push(chunk);
    });

    stream.on('end', async () => {
      const buffer = Buffer.concat(buffers);
      const email = await parser.parse(buffer);
      const emailData = {
        id: uuidv4(),
        from: email.from[0].address,
        subject: email.subject,
        body: email.text || email.html,
        timestamp: Date.now()
      };
      inbox.push(emailData);
      io.emit('email_received', emailData);
      callback();
    });

    stream.on('error', (err) => {
      console.error('SMTP stream error:', err);
      callback();
    });
  }
});

// Serve static files
app.use(express.static('public'));

// Socket.IO connection
io.on('connection', (socket) => {
  console.log('Client connected');

  // Send current inbox to client
  socket.emit('inbox_update', inbox);

  // Handle refresh request
  socket.on('refresh_inbox', () => {
    socket.emit('inbox_update', inbox);
  });

  socket.on('disconnect', () => {
    console.log('Client disconnected');
  });
});

// Start servers
const PORT = 3000;
serverHttp.listen(PORT, () => {
  console.log(`HTTP server running on http://localhost:${PORT}`);
  console.log(`SMTP server running on port 25`);
});

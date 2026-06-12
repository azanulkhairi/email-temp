const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const smtpServer = require('smtp-server').Server;
const { parse } = require('mailparser');
const { v4: uuidv4 } = require('uuid');
const sqlite3 = require('sqlite3').verbose();

const app = express();
const serverHttp = http.createServer(app);
const io = new Server(serverHttp, { cors: { origin: '*' } });

// Initialize SQLite database
const db = new sqlite3.Database(':memory:');
db.serialize(() => {
  db.run(`CREATE TABLE IF NOT EXISTS emails (
    id TEXT PRIMARY KEY,
    from TEXT,
    subject TEXT,
    body TEXT,
    timestamp INTEGER
  )`);
});

// In-memory inbox storage (for real-time updates)
let inbox = [];

// Function to clean up inbox
function cleanInbox() {
  const now = Date.now();
  db.run(`DELETE FROM emails WHERE timestamp < ${now - 10 * 60 * 1000}`);
  inbox = [];
  db.all(`SELECT * FROM emails ORDER BY timestamp DESC`, (err, rows) => {
    if (err) throw err;
    inbox = rows;
  });
}

// Set up interval to clean inbox every 10 minutes
setInterval(cleanInbox, 10 * 60 * 1000);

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
      
      // Save to SQLite database
      db.run(`INSERT INTO emails (id, from, subject, body, timestamp) VALUES (?, ?, ?, ?, ?)`, 
        [emailData.id, emailData.from, emailData.subject, emailData.body, emailData.timestamp]);
      
      // Update in-memory inbox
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

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const SMTPServer = require('smtp-server').SMTPServer;
const { simpleParser } = require('mailparser');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const app = express();
const serverHttp = http.createServer(app);

//  PERBAIKAN 1: Menggunakan serverHttp yang benar
const io = new Server(serverHttp, {
  cors: { origin: "*" }
});

// ----------------------------------------------------
// 1. INITIALIZE DATABASE (SQLite Persistent)
// ----------------------------------------------------
const db = new sqlite3.Database(path.join(__dirname, 'tempmail.db'));

db.serialize(() => {
  //  PERBAIKAN 3: Menambahkan kolom [to] ke dalam struktur tabel
  db.run(`CREATE TABLE IF NOT EXISTS emails (
    id TEXT PRIMARY KEY,
    [from] TEXT, 
    [to] TEXT,
    subject TEXT,
    body TEXT,
    timestamp INTEGER
  )`);
  db.run(`CREATE INDEX IF NOT EXISTS idx_timestamp ON emails(timestamp)`);
});

let inbox = [];

// FUNGSI MEMBERSIHKAN EMAIL JADI 3 JAM
function cleanInbox() {
  const now = Date.now();
  const cutoff = now - 3 * 60 * 60 * 1000; // 3 Jam dalam milidetik
  
  db.run(`DELETE FROM emails WHERE timestamp < ?`, [cutoff], function(err) {
    if (err) {
      console.error("⚠️ [CRON] Gagal membersihkan DB:", err.message);
      return;
    }
    
    db.all(`SELECT * FROM emails ORDER BY timestamp DESC LIMIT 50`, (err, rows) => {
      if (!err) {
        inbox = rows;
        io.emit('inbox_update', inbox);
      }
    });
  });
}
// Jalankan pengecekan rutin setiap 5 menit
setInterval(cleanInbox, 5 * 60 * 1000);

// Load data awal
db.all(`SELECT * FROM emails ORDER BY timestamp DESC LIMIT 50`, (err, rows) => {
  if (!err && rows) inbox = rows;
});

// ----------------------------------------------------
// 2. CONFIGURATION SMTP SERVER (PORT 25)
// ----------------------------------------------------
const smtpServerInstance = new SMTPServer({
  secure: false,
  disabledCommands: ['AUTH', 'STARTTLS'],
  name: 'mail.yourdomain.com', 
  size: 10 * 1024 * 1024, 
  
  onAuth(auth, session, callback) { return callback(null, { user: 'anonymous' }); },
  onMailFrom(address, session, callback) { return callback(); },
  onRcptTo(address, session, callback) { return callback(); },
  onData(stream, session, callback) {
    simpleParser(stream, {})
    .then((parsed) => {
      const safeId = 'msg_' + Date.now() + '_' + Math.random().toString(36).substring(2, 9);
      
      //  PERBAIKAN 2a: Definisikan alamat email penerima dengan aman
      const recipientEmail = parsed.to ? parsed.to.text.toLowerCase().trim() : '';

      const emailData = {
        id: safeId,
        from: parsed.from ? parsed.from.text : 'Unknown Sender',
        to: recipientEmail,
        subject: parsed.subject || '(No Subject)',
        body: parsed.text || parsed.html || '(Pesan Kosong)',
        timestamp: Date.now()
      };

      // Simpan data email ke SQLite database
      db.run(
        `INSERT INTO emails (id, [from], [to], subject, body, timestamp) VALUES (?, ?, ?, ?, ?, ?)`, 
        [emailData.id, emailData.from, emailData.to, emailData.subject, emailData.body, emailData.timestamp], 
        function(dbErr) {
          if (dbErr) {
            console.error("❌ [DB] Insert Error:", dbErr.message);
            return callback(dbErr);
          }

          // Masukkan ke memori antrean inbox teratas (maksimal 100 item)
          if (typeof inbox !== 'undefined'){
             inbox.unshift(emailData);
             if (inbox.length > 100) inbox.pop();
          } 
          
          if (typeof io !== 'undefined' ){
            //  PERBAIKAN 2b: Kirim data secara privat ke kamar email yang dituju saja
            io.to(recipientEmail).emit('inbox_update', [emailData]);
          }

          console.log(`📧 [SMTP] Email masuk untuk: ${recipientEmail} dari: ${emailData.from}`);

          // Beritahu SMTP server pengirim bahwa email sukses diterima
          return callback(null, "Message accepted"); 
        }
      );
    })
    .catch((err) => {
      console.error('❌ [SMTP] Parsing Error:', err);
      return callback(err);
    });
  }
});

app.use(express.static(path.join(__dirname, 'public')));

// ----------------------------------------------------
// 3. SOCKET.IO CONNECTION
// ----------------------------------------------------
io.on('connection', (socket) => {
  console.log('💡 Pengunjung web terhubung:', socket.id);

  socket.on('join_room', (emailUser) => {
    if (emailUser) {
      socket.join(emailUser.toLowerCase().trim());
      console.log(`🔒 Socket ${socket.id} bergabung ke kamar: ${emailUser}`);
    }
  });

  socket.on('disconnect', () => {
    console.log('🔌 Pengunjung terputus:', socket.id);
  });
});

const HTTP_PORT = 3000;   
const SMTP_PORT = 25;   

serverHttp.listen(HTTP_PORT, '0.0.0.0', () => {
  console.log(`🌐 [PROD] Web Frontend jalan di port ${HTTP_PORT}`);
});

smtpServerInstance.listen(SMTP_PORT, '0.0.0.0', () => {
  console.log(`📧 [PROD] Mail SMTP Server jalan di port ${SMTP_PORT}`);
});

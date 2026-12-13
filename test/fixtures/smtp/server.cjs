const {readFileSync} = require('node:fs');
const {SMTPServer} = require('smtp-server');

const [keyPath, certPath, mode = 'tls'] = process.argv.slice(2);
if (!['tls', 'starttls', 'no-starttls'].includes(mode)) throw new Error('Invalid fixture mode');
const server = new SMTPServer({
  secure: mode === 'tls',
  ...(mode === 'no-starttls' ? {disabledCommands: ['STARTTLS']} : {}),
  key: readFileSync(keyPath),
  cert: readFileSync(certPath),
  authMethods: ['PLAIN'],
  onAuth(auth, _session, done) {
    if (auth.password !== 'fixture-password' || !auth.username.endsWith('.example.com')) return done(new Error('Fixture authentication failed'));
    done(null, {user: auth.username});
  },
  onMailFrom(address, session, done) {
    done(address.address === session.user ? null : new Error('Unexpected fixture envelope sender'));
  },
  onRcptTo(address, _session, done) {
    done(address.address === 'lead@example.com' ? null : new Error('Unexpected fixture recipient'));
  },
  onData(stream, session, done) {
    let message = '';
    stream.setEncoding('utf8');
    stream.on('data', chunk => { if (message.length < 8192) message += chunk.slice(0, 8192 - message.length); });
    stream.once('error', done);
    stream.once('end', () => {
      if (/^Subject: Retry fixture\r?$/mi.test(message)) {
        return done(Object.assign(new Error('Temporary fixture rejection'), {responseCode: 451}));
      }
      if (/^Subject: Permanent fixture\r?$/mi.test(message)) {
        return done(Object.assign(new Error('Permanent fixture rejection'), {responseCode: 550}));
      }
      if (/^Subject: Ambiguous fixture\r?$/mi.test(message)) {
        // Drop the connection after consuming DATA, without acknowledging it.
        const connection = [...server.connections].find(connection => connection.session.id === session.id);
        if (!connection) throw new Error('Fixture session missing');
        connection._socket.destroy();
        return;
      }
      done(null, 'queued as fixture-accepted');
    });
  },
});
server.on('error', error => {
  // A client that intentionally rejects the certificate can close mid-handshake.
  if (error.code === 'SocketError' && error.report === false) return;
  console.error(error.message);
  process.exit(1);
});
server.listen(mode === 'tls' ? 465 : 587, '127.0.0.1', () => console.log(`Local SMTP fixture ready: ${mode}`));

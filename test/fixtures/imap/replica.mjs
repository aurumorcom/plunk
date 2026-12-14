import {Server} from 'node:http';

// Fixture only: each real connector entrypoint needs its own health port when
// several processes run inside one test container.
const port = Number(process.argv[2]);
if (!Number.isInteger(port) || port < 18100 || port > 18110) throw new Error('Invalid fixture health port');
const listen = Server.prototype.listen;
Server.prototype.listen = function (requestedPort, ...args) {
  return listen.call(this, requestedPort === 8091 ? port : requestedPort, ...args);
};
const entry = '/app/apps/api/dist/jobs/imap-connector.js';
process.argv[1] = entry;
await import(entry);

import http from 'node:http';

/**
 * Starts a minimal HTTP health-check server required by container hosts such as
 * Hugging Face Spaces (default port 7860 on 0.0.0.0) without exposing secrets.
 * @param {object} [options]
 * @param {string} [options.host='0.0.0.0']
 * @param {number} [options.port=7860]
 * @param {() => object} [options.getStatus]
 * @param {object} [options.logger]
 */
export async function startHealthServer({
  host = '0.0.0.0',
  port = 7860,
  getStatus = () => ({}),
  logger,
} = {}) {
  const startedAt = Date.now();

  const server = http.createServer((req, res) => {
    const path = (req.url || '/').split('?')[0];
    if (req.method === 'GET' && (path === '/' || path === '/health')) {
      const extra = getStatus() || {};
      const payload = JSON.stringify({
        status: 'ok',
        uptimeSeconds: Math.floor((Date.now() - startedAt) / 1000),
        ...extra,
      });
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store',
      });
      res.end(payload);
      return;
    }

    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Not found' }));
  });

  await new Promise((resolve, reject) => {
    const onError = (err) => {
      server.off('listening', onListening);
      reject(err);
    };
    const onListening = () => {
      server.off('error', onError);
      resolve();
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(port, host);
  });

  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : port;
  logger?.info({ host, port: actualPort }, 'Health HTTP server listening');

  return {
    port: actualPort,
    async close() {
      await new Promise((resolve) => {
        server.close(() => resolve());
      });
    },
  };
}

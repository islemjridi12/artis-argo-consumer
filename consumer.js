const amqp = require('amqplib');
const axios = require('axios');
const https = require('https');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://guest:guest@localhost:5672';
const ARGO_URL     = process.env.ARGO_URL     || 'http://localhost:2746';
const NAMESPACE    = process.env.ARGO_NAMESPACE || 'argo';
const ARGO_TOKEN   = process.env.ARGO_TOKEN   || '';

const agent = new https.Agent({ rejectUnauthorized: false, keepAlive: false });

const argo = axios.create({
    baseURL: `${ARGO_URL}/api/v1`,
    headers: {
        'Content-Type': 'application/json',
        'Authorization': `Bearer ${ARGO_TOKEN}`
    },
    httpsAgent: agent,
    timeout: 15000
});

async function submitWorkflow(event, type) {
    const isDemo  = event.accountType === 'DEMO';
    const schema  = isDemo ? `demo_${event.tenantDomain}` : `tenant_${event.tenantDomain}`;
    const db      = isDemo ? 'artisdb_demo' : 'artisdb';
    const PG      = 'postgres://postgres:postgres@postgresql.artis.svc.cluster.local:5432';

    const workflow = {
        namespace: NAMESPACE,
        workflow: {
            apiVersion: 'argoproj.io/v1alpha1',
            kind: 'Workflow',
            metadata: {
                generateName: `${type}-${event.tenantDomain}-`,
                namespace: NAMESPACE
            },
            spec: {
                entrypoint: 'pipeline',
                serviceAccountName: 'argo',
                templates: [
                    {
                        name: 'pipeline',
                        steps: [
                            [{ name: 'create-schema', template: 'create-schema' }],
                            [{ name: 'atlas-schema',  template: 'atlas-schema'  }],
                            [{ name: 'notify',        template: 'notify'        }]
                        ]
                    },
                    {
                        name: 'create-schema',
                        container: {
                            image: 'postgres:15-alpine',
                            command: ['psql'],
                            args: [
                                `${PG}/${db}`,
                                '-c',
                                `CREATE SCHEMA IF NOT EXISTS ${schema};`
                            ]
                        }
                    },
                    {
                        // Atlas image has no shell — call atlas binary directly
                        name: 'atlas-schema',
                        container: {
                            image: 'arigaio/atlas:latest',
                            command: ['/atlas'],
                            args: [
                                'schema', 'apply',
                                '--url', `postgres://postgres:postgres@postgresql.artis.svc.cluster.local:5432/${db}?search_path=${schema}&sslmode=disable`,
                                '--to', 'file:///migrations/schema.hcl',
                                '--auto-approve'
                            ],
                            volumeMounts: [{ name: 'migrations', mountPath: '/migrations' }]
                        },
                        volumes: [{ name: 'migrations', configMap: { name: 'atlas-migrations' } }]
                    },
                    {
                        name: 'notify',
                        container: {
                            image: 'curlimages/curl:latest',
                            command: ['sh', '-c'],
                            args: [
                                `curl -s -X POST http://saas-platform.artis.svc.cluster.local:8081/api/internal/provisioning/complete -H "Content-Type: application/json" -d '{"requestId":"${event.requestId}","domain":"${event.tenantDomain}","status":"SUCCESS"}' && echo "Notified"`
                            ]
                        }
                    }
                ]
            }
        }
    };

    try {
        const res = await argo.post(`/workflows/${NAMESPACE}`, workflow);
        console.log(`[ARGO] Workflow submitted → ${res.data.metadata.name}`);
    } catch (err) {
        const detail = err.response?.data || err.message;
        console.error(`[ARGO] Failed to submit workflow:`, JSON.stringify(detail));
        throw err;
    }
}

async function start() {
    console.log('[CONSUMER] Connecting to RabbitMQ...');
    console.log('[CONSUMER] ARGO_URL =', ARGO_URL);
    console.log('[CONSUMER] TOKEN =', ARGO_TOKEN ? 'SET' : 'NOT SET');

    const conn    = await amqp.connect(RABBITMQ_URL);
    const channel = await conn.createChannel();
    channel.prefetch(1);

    const queues = {
        'provisioning.create':  (e) => submitWorkflow(e, 'provision'),
        'provisioning.migrate': (e) => submitWorkflow(e, 'migrate'),
        'provisioning.expire':  (e) => console.log(`[CONSUMER] Expire → ${e.tenantDomain}`)
    };

    for (const [queue, handler] of Object.entries(queues)) {
        await channel.assertQueue(queue, { durable: true });
        channel.consume(queue, async (msg) => {
            if (!msg) return;
            try {
                const event = JSON.parse(msg.content.toString());
                console.log(`[RABBIT] Received ${queue} → domain=${event.tenantDomain}`);
                await handler(event);
                channel.ack(msg);
                console.log(`[RABBIT] ACK → ${queue}`);
            } catch (err) {
                console.error(`[RABBIT] Error on ${queue}:`, err.message);
                channel.nack(msg, false, false);
            }
        });
        console.log(`[RABBIT] Listening → ${queue}`);
    }

    console.log('[CONSUMER] Ready — waiting for messages...');

    conn.on('error', (err) => {
        console.error('[RABBIT] Connection error:', err.message);
        process.exit(1);
    });
}

start().catch(err => {
    console.error('[FATAL]', err.message);
    process.exit(1);
});

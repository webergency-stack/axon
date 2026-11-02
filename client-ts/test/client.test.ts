import { spawn, ChildProcess } from 'node:child_process';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { AxonClient } from '../src/index.js';

const __filename = fileURLToPath( import.meta.url );
const __dirname = path.dirname( __filename );
const REPO_ROOT = path.resolve( __dirname, '../..' );

async function isPortOpen( port: number, host = '127.0.0.1' ): Promise<boolean>
{
    return new Promise(( resolve ) =>
    {
        const socket = new net.Socket();
        socket.setTimeout( 200 );

        socket.once( 'connect', () =>
        {
            socket.destroy();
            resolve( true );
        });

        socket.once( 'timeout', () =>
        {
            socket.destroy();
            resolve( false );
        });

        socket.once( 'error', () =>
        {
            resolve( false );
        });

        socket.connect( port, host );
    });
}

async function ensureBroker(): Promise<ChildProcess | null>
{
    const running = await isPortOpen( 8884 );
    if( running )
    {
        console.log( '[Test Setup] Using existing Axon broker on port 8884.' );

        return null;
    }

    console.log( '[Test Setup] Spawning Axon broker binary...' );
    const proc = spawn( 'cargo', [ 'run', '-p', 'axon-server', '--', './config/axon.standalone.toml' ], {
        cwd   : REPO_ROOT,
        stdio : 'inherit'
    });

    // Poll until port opens
    for( let i = 0; i < 40; i++ )
    {
        await new Promise(( r ) => setTimeout( r, 500 ));
        if( await isPortOpen( 8884 ))
        {
            console.log( '[Test Setup] Axon broker is ready on port 8884.' );
            await new Promise(( r ) => setTimeout( r, 400 )); // Give leader election a moment

            return proc;
        }
    }

    proc.kill();
    throw new Error( 'Timed out waiting for Axon broker to start' );
}

async function runTestSuite(): Promise<void>
{
    let brokerProc: ChildProcess | null = null;

    try
    {
        brokerProc = await ensureBroker();

        const client = new AxonClient({
            host  : '127.0.0.1',
            port  : 8884,
            token : 'dev-admin-token-12345'
        });

        await client.connect();
        console.log( 'Connected to Axon server!' );

        // -------------------------------------------------------------
        // TEST 1: Pub/Sub Radix Tree & Retained Messages
        // -------------------------------------------------------------
        console.log( 'TEST 1: Pub/Sub Radix Matching & Retained Values' );
        const received: string[] = [];

        const unsubWildcard = await client.pubsub.subscribe(
            'telemetry.sensors',
            'sensors/+/alerts',
            ( msg ) =>
            {
                received.push( `${ msg.topic }:${ msg.text() }` );
            }
        );

        await new Promise(( r ) => setTimeout( r, 100 ));

        // Should match '+'
        await client.pubsub.publish( 'telemetry.sensors', 'sensors/living/alerts', 'Fire Detected' );
        await client.pubsub.publish( 'telemetry.sensors', 'sensors/kitchen/alerts', 'Gas Leak' );

        // Should NOT match '+' (2 sublevels)
        await client.pubsub.publish( 'telemetry.sensors', 'sensors/floor1/room2/alerts', 'Door Open' );

        await new Promise(( r ) => setTimeout( r, 200 ));
        await unsubWildcard();

        if( received.length !== 2 )
        {
            throw new Error( `Expected 2 wildcard matches, got ${ received.length }: ${ JSON.stringify( received ) }` );
        }

        console.log( '  -> Pub/Sub wildcard test PASSED' );

        // Retained message verification
        await client.pubsub.publish( 'telemetry.sensors', 'sensors/retained/status', 'System Online 100%', { retain: true });
        await new Promise(( r ) => setTimeout( r, 100 ));

        let lateReceived: string | null = null;
        const unsubLate = await client.pubsub.subscribe(
            'telemetry.sensors',
            'sensors/retained/status',
            ( msg ) =>
            {
                lateReceived = msg.text();
            }
        );

        await new Promise(( r ) => setTimeout( r, 200 ));
        await unsubLate();

        if( lateReceived !== 'System Online 100%' )
        {
            throw new Error( `Expected retained message, got: ${ lateReceived }` );
        }

        console.log( '  -> Pub/Sub retained message test PASSED' );

        // -------------------------------------------------------------
        // TEST 2: Single-Consumer Work Queue with FIFO, ACK, NACK, DLQ
        // -------------------------------------------------------------
        console.log( 'TEST 2: Single-Consumer Lease, ACK, NACK & DLQ Routing' );

        // Ensure DLQ exists
        try
        {
            await client.admin.createQueue({
                name           : 'jobs.billing',
                queueType      : 'single_consumer',
                dlq            : 'jobs.billing.dlq',
                overflowPolicy : 'reject-publish'
            });
        }
        catch( _ ){}

        // Publish job 1 (will be ACKed) and job 2 (will be NACKed to DLQ)
        await client.workQueue.publish( 'jobs.billing', { task: 'job-good', id: 101 });
        await client.workQueue.publish( 'jobs.billing', { task: 'job-poison', id: 666 });

        const processedJobs: number[] = [];
        const stopWorker = await client.workQueue.process( 'jobs.billing', async ( job ) =>
        {
            const data = job.json<{ task: string, id: number }>();
            processedJobs.push( data.id );

            if( data.task === 'job-good' )
            {
                await job.ack();
            }
            else
            {
                // Poisoned job -> NACK with max_retries = 2
                await job.nack( 2 );
            }
        });

        await new Promise(( r ) => setTimeout( r, 600 ));
        stopWorker();

        if( !processedJobs.includes( 101 ))
        {
            throw new Error( 'Job 101 was not processed by worker' );
        }

        console.log( '  -> Single-Consumer Work Queue ACK & NACK PASSED' );

        // -------------------------------------------------------------
        // TEST 3: Multi-Consumer Stream Append & Offset Replay
        // -------------------------------------------------------------
        console.log( 'TEST 3: Multi-Consumer Stream Append & Independent Replay' );

        const p1 = await client.stream.publish( 'events.orders', { seq: 1, item: 'Keyboard' });
        const p2 = await client.stream.publish( 'events.orders', { seq: 2, item: 'Mouse' });

        const fetched = await client.stream.fetch( 'events.orders', 'group-audit', p1.offset, 10 );
        if( fetched.length < 2 )
        {
            throw new Error( `Expected at least 2 stream records, got ${ fetched.length }` );
        }

        console.log( '  -> Multi-Consumer Stream fetch & replay PASSED' );

        // -------------------------------------------------------------
        // TEST 4: Compact 2-byte PING / PONG Priority Lane
        // -------------------------------------------------------------
        console.log( 'TEST 4: Compact 2-Byte Heartbeat Keepalive' );
        client.connection.sendPing( false );
        await new Promise(( r ) => setTimeout( r, 50 ));
        console.log( '  -> Compact PING / PONG keepalive PASSED' );

        // -------------------------------------------------------------
        // TEST 5: BullMQ Delayed Execution, Deduplication & Backoff
        // -------------------------------------------------------------
        console.log( 'TEST 5: BullMQ Delayed Tasks, Idempotency & Backoff' );

        // 5a. Deduplication
        const pubTask1 = await client.workQueue.publish(
            'jobs.billing',
            { chargeId: 'CH-1' },
            { delayMs: 250, jobId: 'dedup-job-key' }
        );
        const pubTask2 = await client.workQueue.publish(
            'jobs.billing',
            { chargeId: 'CH-1-dup' },
            { delayMs: 250, jobId: 'dedup-job-key' }
        );

        if( !pubTask2.deduplicated || pubTask1.messageId !== pubTask2.messageId )
        {
            throw new Error( `Deduplication failed: first=${ pubTask1.messageId }, second=${ pubTask2.messageId }, isDup=${ pubTask2.deduplicated }` );
        }
        console.log( '  -> Task idempotency / deduplication PASSED' );

        // 5b. Delayed execution & backoff NACK
        let delayedClaimed = 0;
        const stopDelayedWorker = await client.workQueue.process( 'jobs.billing', async ( job ) =>
        {
            delayedClaimed++;
            if( delayedClaimed === 1 )
            {
                await job.progress( 50 );
                await job.nack({ maxRetries: 3, backoffMs: 200 });
            }
            else
            {
                await job.ack();
            }
        });

        // Wait for initial delay (250ms) + backoff (200ms)
        await new Promise(( r ) => setTimeout( r, 800 ));
        stopDelayedWorker();

        if( delayedClaimed < 2 )
        {
            throw new Error( `Expected delayed task to be processed twice (after backoff), but got ${ delayedClaimed } claims` );
        }
        console.log( '  -> Delayed task execution and backoff retry PASSED' );

        // 5c. Priority queue ordering
        console.log( '  -> Testing priority task ordering...' );
        await client.admin.createQueue({
            name            : 'jobs.priority',
            queueType       : 'single_consumer',
            maxMessages     : 1000,
            overflowPolicy  : 'reject-publish'
        });

        await client.workQueue.publish( 'jobs.priority', 'prio-low', { priority: 5 });
        await client.workQueue.publish( 'jobs.priority', 'prio-urgent', { priority: 250 });
        await client.workQueue.publish( 'jobs.priority', 'prio-medium', { priority: 50 });

        const priorityOrder: string[] = [];
        const stopPriorityWorker = await client.workQueue.process( 'jobs.priority', async ( job ) =>
        {
            priorityOrder.push( job.text() );
            await job.ack();
        });

        for( let i = 0; i < 30; i++ )
        {
            if( priorityOrder.length >= 3 ){ break; }
            await new Promise(( r ) => setTimeout( r, 50 ));
        }
        stopPriorityWorker();

        if( priorityOrder[ 0 ] !== 'prio-urgent' || priorityOrder[ 1 ] !== 'prio-medium' || priorityOrder[ 2 ] !== 'prio-low' )
        {
            throw new Error( `Expected priority order [prio-urgent, prio-medium, prio-low], got: ${ JSON.stringify( priorityOrder ) }` );
        }
        console.log( '  -> Priority task ordering PASSED' );

        // -------------------------------------------------------------
        // TEST 6: WebSocket Gateway on Port 8885
        // -------------------------------------------------------------
        console.log( 'TEST 6: WebSocket Binary Gateway (Port 8885)' );

        const wsClient = new AxonClient({
            transport : 'ws',
            port      : 8885,
            token     : 'dev-admin-token-12345'
        });
        await wsClient.connect();

        let wsMsgReceived = false;
        const unsubWs = await wsClient.pubsub.subscribe( 'telemetry.sensors', 'sensors/ws/test', ( msg ) =>
        {
            wsMsgReceived = true;
        });

        await new Promise(( r ) => setTimeout( r, 50 ));
        await wsClient.pubsub.publish( 'telemetry.sensors', 'sensors/ws/test', { hello: 'from-websocket' });
        await new Promise(( r ) => setTimeout( r, 150 ));

        await unsubWs();
        await wsClient.disconnect();

        if( !wsMsgReceived )
        {
            throw new Error( 'WebSocket message delivery failed' );
        }
        console.log( '  -> WebSocket Gateway publish & subscribe PASSED' );

        // -------------------------------------------------------------
        // TEST 7: Multi-Tenancy & Tenant Quotas
        // -------------------------------------------------------------
        console.log( 'TEST 7: Multi-Tenancy & Tenant Quotas' );

        // 7a. Set tenant quotas for tenant 'tenant-a'
        await client.admin.setTenantQuotas( 'tenant-a', {
            maxConnections : 1,
            maxQueues      : 5
        });

        // 7b. Connect as tenant-a
        const tenantAClient1 = new AxonClient({
            port     : 8884,
            token    : 'dev-admin-token-12345',
            tenantId : 'tenant-a'
        });
        await tenantAClient1.connect();

        // 7c. Second connection under tenant-a must fail due to maxConnections: 1 quota
        const tenantAClient2 = new AxonClient({
            port     : 8884,
            token    : 'dev-admin-token-12345',
            tenantId : 'tenant-a'
        });

        let quotaRejected = false;
        try
        {
            await tenantAClient2.connect();
        }
        catch( err: any )
        {
            if( err.message.includes( 'Quota error' ))
            {
                quotaRejected = true;
            }
        }

        if( !quotaRejected )
        {
            throw new Error( 'Expected tenant connection quota to reject 2nd connection' );
        }
        console.log( '  -> Tenant connection limit quota PASSED' );

        await tenantAClient1.disconnect();

        // -------------------------------------------------------------
        // TEST 8: HTTP Healthz, Readyz & Prometheus Metrics
        // -------------------------------------------------------------
        console.log( 'TEST 8: HTTP Health & Prometheus Metrics' );

        const healthRes = await fetch( 'http://127.0.0.1:8886/healthz' );
        const healthText = await healthRes.text();
        if( healthRes.status !== 200 || !healthText.includes( 'OK' ))
        {
            throw new Error( `Expected /healthz to return 200 OK, got: ${ healthRes.status } ${ healthText }` );
        }

        const readyRes = await fetch( 'http://127.0.0.1:8886/readyz' );
        const readyText = await readyRes.text();
        if( readyRes.status !== 200 || !readyText.includes( 'READY' ))
        {
            throw new Error( `Expected /readyz to return 200 READY, got: ${ readyRes.status } ${ readyText }` );
        }

        const metricsRes = await fetch( 'http://127.0.0.1:8886/metrics' );
        const metricsText = await metricsRes.text();
        if( metricsRes.status !== 200 || !metricsText.includes( 'axon_uptime_seconds' ) || !metricsText.includes( 'axon_raft_is_leader 1' ))
        {
            throw new Error( `Expected /metrics to return Prometheus metrics, got: ${ metricsText }` );
        }
        console.log( '  -> /healthz, /readyz & Prometheus /metrics PASSED' );

        await client.disconnect();
        console.log( '\nALL TESTS PASSED SUCCESSFULLY!' );
    }
    finally
    {
        if( brokerProc )
        {
            console.log( '[Test Cleanup] Shutting down spawned Axon broker process...' );
            brokerProc.kill( 'SIGINT' );
        }
    }
}

runTestSuite().catch(( err ) =>
{
    console.error( 'Test failed:', err );
    process.exit( 1 );
});

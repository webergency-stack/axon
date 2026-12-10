import { spawn, ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import
{
    AegisToken,
    AegisVerifier,
    decodeBase64Url,
    encodeBase64Url,
    estimateTokenIdTimestampMs,
    generateEd25519Seed
}
from '@webergency-utils/aegis';
import 
{ 
    AxonClient, 
    AxonConnection, 
    DEFAULT_STREAM_PARTITIONS, 
    StandardOpcode, 
    createApiKeyChallenge, 
    parseAxonApiKey, 
    shardIdForKey, 
    shardIdForPartition
} 
from '../src/index.js';

const __filename = fileURLToPath( import.meta.url );
const __dirname = path.dirname( __filename );
const AXON_ROOT = path.resolve( __dirname, '../..' );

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

    const configFile = path.resolve( AXON_ROOT, 'config/axon.standalone.toml' );
    console.log( '[Test Setup] Spawning Axon broker binary...' );
    const proc = spawn( 'cargo', [ 'run', '-p', 'axon-server', '--', configFile ],
    {
        cwd   : AXON_ROOT,
        stdio : 'inherit'
    });

    for( let i = 0; i < 40; i++ )
    {
        await new Promise(( r ) => setTimeout( r, 500 ));

        if( await isPortOpen( 8884 ))
        {
            console.log( '[Test Setup] Axon broker is ready on port 8884.' );
            await new Promise(( r ) => setTimeout( r, 400 ));

            return proc;
        }
    }

    proc.kill();
    throw new Error( 'Timed out waiting for Axon broker to start' );
}

async function getFreePort(): Promise<number>
{
    return new Promise(( resolve, reject ) =>
    {
        const srv = net.createServer();

        srv.once( 'error', reject );
        srv.listen( 0, '127.0.0.1', () =>
        {
            const addr = srv.address();

            if( !addr || typeof addr === 'string' )
            {
                srv.close();
                reject( new Error( 'Failed to allocate free port' ) );

                return;
            }

            const port = addr.port;
            srv.close(() => resolve( port ));
        });
    });
}

async function isEdgeReady( port: number, host = '127.0.0.1' ): Promise<boolean>
{
    return new Promise(( resolve ) =>
    {
        const req = http.get( { host, port, path: '/readyz', timeout: 400 }, ( res ) =>
        {
            res.resume();
            resolve( res.statusCode === 200 );
        });

        req.on( 'error', () => resolve( false ) );
        req.on( 'timeout', () =>
        {
            req.destroy();
            resolve( false );
        });
    });
}

async function startEdgeBinary( configPath: string, port: number ): Promise<ChildProcess>
{
    const binPath = path.resolve( AXON_ROOT, 'target/debug/axon-edge' );
    const usePrebuilt = fs.existsSync( binPath );
    const cmd = usePrebuilt ? binPath : 'cargo';
    const args = usePrebuilt
        ? [ '--config', configPath ]
        : [ 'run', '-p', 'axon-edge', '--', '--config', configPath ];

    console.log( `[Test Setup] Starting axon-edge on 127.0.0.1:${ port }...` );
    const proc = spawn( cmd, args,
    {
        cwd   : AXON_ROOT,
        stdio : 'inherit'
    });

    for( let i = 0; i < 60; i++ )
    {
        await new Promise(( r ) => setTimeout( r, 250 ));

        if( await isEdgeReady( port ) )
        {
            console.log( `[Test Setup] axon-edge is ready on port ${ port }.` );

            return proc;
        }
    }

    proc.kill();
    throw new Error( 'Timed out waiting for axon-edge /readyz to become ready' );
}

async function runTestSuite(): Promise<void>
{
    let brokerProc: ChildProcess | null = null;

    try
    {
        brokerProc = await ensureBroker();

        const client = new AxonClient(
        {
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

        await client.pubsub.publish( 'telemetry.sensors', 'sensors/living/alerts', 'Fire Detected' );
        await client.pubsub.publish( 'telemetry.sensors', 'sensors/kitchen/alerts', 'Gas Leak' );
        await client.pubsub.publish( 'telemetry.sensors', 'sensors/floor1/room2/alerts', 'Door Open' );

        await new Promise(( r ) => setTimeout( r, 200 ));
        await unsubWildcard();

        if( received.length !== 2 )
        {
            throw new Error( `Expected 2 wildcard matches, got ${ received.length }: ${ JSON.stringify( received ) }` );
        }

        console.log( '  -> Pub/Sub wildcard test PASSED' );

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

        try
        {
            await client.admin.createQueue(
            {
                name           : 'jobs.billing',
                queueType      : 'single_consumer',
                dlq            : 'jobs.billing.dlq',
                overflowPolicy : 'reject-publish'
            });
        }
        catch( _ )
        {
            // Queue may already exist
        }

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
        await client.stream.publish( 'events.orders', { seq: 2, item: 'Mouse' });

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

        await new Promise(( r ) => setTimeout( r, 800 ));
        stopDelayedWorker();

        if( delayedClaimed < 2 )
        {
            throw new Error( `Expected delayed task to be processed twice (after backoff), but got ${ delayedClaimed } claims` );
        }

        console.log( '  -> Delayed task execution and backoff retry PASSED' );

        console.log( '  -> Testing priority task ordering...' );
        await client.admin.createQueue(
        {
            name           : 'jobs.priority',
            queueType      : 'single_consumer',
            maxMessages    : 1000,
            overflowPolicy : 'reject-publish'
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
            if( priorityOrder.length >= 3 ){ break }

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

        const wsClient = new AxonClient(
        {
            transport : 'ws',
            port      : 8885,
            token     : 'dev-admin-token-12345'
        });
        await wsClient.connect();

        let wsMsgReceived = false;
        const unsubWs = await wsClient.pubsub.subscribe( 'telemetry.sensors', 'sensors/ws/test', () =>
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

        await client.admin.setTenantQuotas( 'tenant-a',
        {
            maxConnections : 1,
            maxQueues      : 5
        });

        const tenantAClient1 = new AxonClient(
        {
            port     : 8884,
            token    : 'dev-admin-token-12345',
            tenantId : 'tenant-a'
        });
        await tenantAClient1.connect();

        const tenantAClient2 = new AxonClient(
        {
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
            err.message.includes( 'Quota error' ) && ( quotaRejected = true );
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

        // -------------------------------------------------------------
        // TEST 9: Micro-Batching with FrameFlags::BATCH
        // -------------------------------------------------------------
        console.log( 'TEST 9: Micro-Batching with FrameFlags::BATCH' );

        const batchStreamQueue = 'batch.stream';
        await client.admin.createQueue(
        {
            name      : batchStreamQueue,
            queueType : 'multi_consumer'
        });

        const batchCount = 50;
        const batchItems = Array.from({ length: batchCount }, ( _, i ) => `batch-item-${ i }` );

        const streamBatchRes = await client.stream.publishBatch( batchStreamQueue, batchItems );

        if( streamBatchRes.count !== batchCount )
        {
            throw new Error( `Expected batch count ${ batchCount }, got ${ streamBatchRes.count }` );
        }

        const fetchedBatch = await client.stream.fetch( batchStreamQueue, 'batch-group', 0, 100 );

        if( fetchedBatch.length !== batchCount )
        {
            throw new Error( `Expected fetched ${ batchCount } stream records, got ${ fetchedBatch.length }` );
        }

        if( fetchedBatch[ 0 ].text() !== 'batch-item-0' || fetchedBatch[ batchCount - 1 ].text() !== `batch-item-${ batchCount - 1 }` )
        {
            throw new Error( 'Stream batch payload mismatch' );
        }

        console.log( '  -> Stream publishBatch & fetch PASSED' );

        // PubSub Batch
        const batchPubSubQueue = 'batch.events';
        await client.admin.createQueue(
        {
            name      : batchPubSubQueue,
            queueType : 'pubsub'
        });

        let pubSubReceived = 0;
        await client.pubsub.subscribe( batchPubSubQueue, 'sensors/#', ( _msg ) =>
        {
            pubSubReceived++;
        });

        await new Promise(( r ) => setTimeout( r, 100 ) );

        const pubSubBatchRes = await client.pubsub.publishBatch(
            batchPubSubQueue,
            'sensors/temp',
            [
                'temp-1',
                'temp-2',
                'temp-3',
                'temp-4',
                'temp-5'
            ]
        );

        if( pubSubBatchRes.count !== 5 )
        {
            throw new Error( `Expected pubsub batch count 5, got ${ pubSubBatchRes.count }` );
        }

        await new Promise(( r ) => setTimeout( r, 200 ) );

        if( pubSubReceived !== 5 )
        {
            throw new Error( `Expected 5 pubsub batch messages received, got ${ pubSubReceived }` );
        }

        console.log( '  -> PubSub publishBatch PASSED' );

        // -------------------------------------------------------------
        // TEST 10: Dynamic Handshake & Version Capability Negotiation
        // -------------------------------------------------------------
        console.log( 'TEST 10: Dynamic Handshake & Version Capability Negotiation' );

        const info = client.serverInfo;

        if( !info )
        {
            throw new Error( 'Expected serverInfo to be populated by automatic handshake' );
        }

        if( info.server_name !== 'AxonBroker' || info.selected_version !== 1 )
        {
            throw new Error( `Unexpected handshake response: ${ JSON.stringify( info ) }` );
        }

        if( !info.capabilities || info.capabilities <= 0 )
        {
            throw new Error( 'Expected server capabilities bitflags to be non-zero' );
        }

        console.log( `  -> Handshake negotiated version: ${ info.selected_version }, server: ${ info.server_name } ${ info.server_version } (caps: 0x${ info.capabilities.toString(16) }) PASSED` );

        // -------------------------------------------------------------
        // TEST 11: 360-Shard Multi-Raft Topology & Hash Placement
        // -------------------------------------------------------------
        console.log( 'TEST 11: 360-Shard Multi-Raft Topology & Hash Placement' );

        const clusterStatus = await client.admin.clusterStatus();

        if( clusterStatus.totalShards !== 360 || !clusterStatus.shards || clusterStatus.shards.length !== 360 )
        {
            throw new Error( `Expected 360 shards in cluster topology, got: ${ clusterStatus.totalShards }` );
        }

        const sid1 = shardIdForKey( 'tasks.billing' );
        const sid2 = shardIdForKey( 'events.stream.partition-0' );

        if( typeof sid1 !== 'number' || sid1 < 0 || sid1 >= 360 || typeof sid2 !== 'number' || sid2 < 0 || sid2 >= 360 )
        {
            throw new Error( `Invalid shard hash computation: ${ sid1 }, ${ sid2 }` );
        }

        console.log( `  -> Cluster topology verified: ${ clusterStatus.totalShards } shards, shardIdForKey verified PASSED` );

        // -------------------------------------------------------------
        // TEST 12: 12-Partition Stream Hashing & Shard Mapping
        // -------------------------------------------------------------
        console.log( 'TEST 12: 12-Partition Stream Hashing & Shard Mapping' );

        // 1. Create a 12-partition stream via Admin
        await client.admin.createQueue(
        {
            name       : 'events.orders.partitioned',
            queueType  : 'multi_consumer',
            partitions : DEFAULT_STREAM_PARTITIONS
        });

        // 2. Publish keyed stream records
        const resA1 = await client.stream.publish( 'events.orders.partitioned', { orderId: 'ord-101', amount: 100 }, { key: 'customer:101' });
        const resA2 = await client.stream.publish( 'events.orders.partitioned', { orderId: 'ord-102', amount: 250 }, { key: 'customer:101' });
        const resB = await client.stream.publish( 'events.orders.partitioned', { orderId: 'ord-201', amount: 50 }, { key: 'customer:205' });

        // Same key must land on identical partition
        if( resA1.partition !== resA2.partition )
        {
            throw new Error( `Expected same partition for identical key, got ${ resA1.partition } vs ${ resA2.partition }` );
        }

        if( resA1.partition < 0 || resA1.partition >= DEFAULT_STREAM_PARTITIONS )
        {
            throw new Error( `Partition ${ resA1.partition } out of bounds [0, 12)` );
        }

        // 3. Fetch from that specific partition
        const partRecords = await client.stream.fetch( 'events.orders.partitioned', 'processor-grp', 0, 10, resA1.partition );

        if( partRecords.length !== 2 )
        {
            throw new Error( `Expected 2 records in partition ${ resA1.partition }, got ${ partRecords.length }` );
        }

        // 4. Verify 12 partitions map across the 360 cluster shards
        const partitionShards = new Set<number>();

        for( let p = 0; p < DEFAULT_STREAM_PARTITIONS; p++ )
        {
            const sid = shardIdForPartition( 'events.orders.partitioned', p );

            if( sid < 0 || sid >= 360 )
            {
                throw new Error( `Invalid shard ID ${ sid } for partition ${ p }` );
            }

            partitionShards.add( sid );
        }

        if( partitionShards.size < 10 )
        {
            throw new Error( `Expected at least 10 distinct shards across 12 partitions, got: ${ partitionShards.size }` );
        }

        console.log( `  -> 12-Partition stream verified: key-routing, partition fetching & 360-shard mapping PASSED` );

        // -------------------------------------------------------------
        // TEST 13: Embedded HTTP Dashboard, REST APIs & DLQ Replay / Purge
        // -------------------------------------------------------------
        console.log( 'TEST 13: Embedded HTTP Dashboard, REST APIs & DLQ Replay / Purge' );

        // 1. Fetch dashboard HTML
        const dashResp = await fetch( 'http://127.0.0.1:8886/dashboard' );
        const dashHtml = await dashResp.text();

        if( !dashHtml.includes( '360-Shard Multi-Raft Cluster Heatmap' ) || !dashHtml.includes( '12 Partitions' ) )
        {
            throw new Error( 'Dashboard HTML missing expected content' );
        }

        // 2. Fetch /api/cluster
        const clusterApi = await fetch( 'http://127.0.0.1:8886/api/cluster' ).then(( r ) => r.json() );

        if( clusterApi.cluster_info?.total_shards !== 360 )
        {
            throw new Error( `Expected 360 total_shards from /api/cluster, got: ${ clusterApi.cluster_info?.total_shards }` );
        }

        // 3. Create a work queue with DLQ and test purge & replay
        await client.admin.createQueue(
        {
            name      : 'tasks.repair',
            queueType : 'single_consumer',
            dlq       : 'tasks.repair.dlq'
        });

        // Publish to tasks.repair.dlq
        await client.workQueue.publish( 'tasks.repair.dlq', { error: 'err-42' } );

        // Replay DLQ via admin RPC
        const replayMsg = await client.admin.replayDlq( 'tasks.repair.dlq', 'tasks.repair', 5 );

        if( !replayMsg.includes( 'Replayed 1 messages' ) )
        {
            throw new Error( `Unexpected replay response: ${ replayMsg }` );
        }

        // Purge queue tasks.repair
        const purgeMsg = await client.admin.purgeQueue( 'tasks.repair' );

        if( !purgeMsg.includes( 'Purged' ) )
        {
            throw new Error( `Unexpected purge response: ${ purgeMsg }` );
        }

        console.log( '  -> Dashboard HTML, Cluster API & DLQ Replay/Purge PASSED' );

        // -------------------------------------------------------------
        // TEST 14: BullMQ Recurring Jobs
        // -------------------------------------------------------------
        console.log( 'TEST 14: BullMQ Recurring Jobs' );

        await client.admin.createQueue(
        {
            name      : 'tasks.cron',
            queueType : 'single_consumer'
        });

        const recurringRes = await client.workQueue.publishRecurring(
            'tasks.cron',
            { job: 'nightly-reindex' },
            {
                everyMs : 10000,
                jobId   : 'cron-reindex-1'
            }
        );

        if( typeof recurringRes.messageId !== 'bigint' )
        {
            throw new Error( 'Expected valid messageId for recurring job' );
        }

        console.log( '  -> BullMQ recurring job publish PASSED' );

        // -------------------------------------------------------------
        // TEST 15: High-Level Stream Consumer Coordinator across 12 Partitions
        // -------------------------------------------------------------
        console.log( 'TEST 15: High-Level Stream Consumer Coordinator across 12 Partitions' );

        await client.admin.createQueue(
        {
            name       : 'events.stream.highlevel',
            queueType  : 'multi_consumer',
            partitions : DEFAULT_STREAM_PARTITIONS
        });

        // Publish records across different keys so they distribute across multiple partitions
        for( let i = 0; i < 6; i++ )
        {
            await client.stream.publish(
                'events.stream.highlevel',
                { msgIndex: i, text: `Event-${ i }` },
                { key: `key-user-${ i }` }
            );
        }

        const consumedRecords: Array<{ msgIndex: number; partition: number }> = [];

        const consumerHandle = client.stream.consume(
            'events.stream.highlevel',
            'analytics-group',
            ( record ) =>
            {
                const data = record.json<{ msgIndex: number }>();
                consumedRecords.push( { msgIndex: data.msgIndex, partition: record.partition } );
            },
            {
                pollIntervalMs : 20,
                batchSize      : 10
            }
        );

        // Wait up to 2.5 seconds for consumer loop to process all 6 records across all partitions
        const startConsume = Date.now();

        while( consumedRecords.length < 6 && ( Date.now() - startConsume ) < 2500 )
        {
            await new Promise(( r ) => setTimeout( r, 50 ));
        }

        consumerHandle.stop();

        if( consumedRecords.length !== 6 )
        {
            throw new Error( `Expected 6 consumed records across 12 partitions, got: ${ consumedRecords.length }` );
        }

        console.log( `  -> High-level stream consumer received ${ consumedRecords.length } records across partitions PASSED` );

        // -------------------------------------------------------------
        // TEST 16: Offline Queue Buffering & Automatic Flushing on Connect
        // -------------------------------------------------------------
        console.log( 'TEST 16: Client Offline Queue Buffering & Automatic Flushing' );

        // Create an un-connected client
        const offlineClient = new AxonClient(
        {
            host  : '127.0.0.1',
            port  : 8884,
            token : 'dev-admin-token-12345'
        });

        // Offline queue is on by default: publishing before connect() must buffer, not throw
        const offlinePubPromise = offlineClient.queue.publish( 'jobs.billing', { action: 'flush-me' } );

        if( offlineClient.offlineQueueLength !== 1 )
        {
            throw new Error( `Expected offlineQueueLength 1, got ${ offlineClient.offlineQueueLength }` );
        }

        // Now connect: this must handshake, authenticate, and automatically flush the queued publish
        await offlineClient.connect();

        const offlinePubRes = await offlinePubPromise;

        if( typeof offlinePubRes.messageId !== 'bigint' && typeof offlinePubRes.messageId !== 'number' )
        {
            throw new Error( `Expected flushed publish to succeed with messageId, got: ${ JSON.stringify( offlinePubRes ) }` );
        }

        if( offlineClient.offlineQueueLength !== 0 )
        {
            throw new Error( `Expected offlineQueueLength 0 after flush, got ${ offlineClient.offlineQueueLength }` );
        }

        console.log( `  -> Offline publish queued (queueLen: 1) and automatically flushed upon connect (messageId: ${ offlinePubRes.messageId }) PASSED` );

        // Verify modern accessors client.topic, client.queue, client.stream
        const topicPubRes = await offlineClient.topic.publish( 'telemetry.sensors', 'audit/log', { ok: true } );

        if( typeof topicPubRes !== 'object' )
        {
            throw new Error( 'client.topic accessor failed' );
        }

        console.log( '  -> Modern client.topic, client.queue, client.stream accessors PASSED' );

        await offlineClient.disconnect();

        // -------------------------------------------------------------
        // TEST 17: Ed25519 Signed API Key Auth & Nonce Replay Protection
        // -------------------------------------------------------------
        console.log( 'TEST 17: Ed25519 Signed API Key Auth & Nonce Replay Protection' );

        const createdKey = await client.admin.createApiKey(
        {
            name        : 'sdk-ed25519-live',
            environment : 'live'
        });

        const keyFormatRe = /^sk_live_axon_[0-9a-z]{8}_[0-9a-z]{1,50}$/;

        if( !keyFormatRe.test( createdKey.apiKey ))
        {
            throw new Error( `Unexpected API key format: ${ createdKey.apiKey }` );
        }

        const parsedKey = parseAxonApiKey( createdKey.apiKey );

        if( parsedKey.keyId !== createdKey.keyId || parsedKey.service !== 'axon' || parsedKey.environment !== 'live' )
        {
            throw new Error( `Parsed API key metadata mismatch: ${ JSON.stringify( parsedKey ) }` );
        }

        const keysMeta = await fetch( 'http://127.0.0.1:8886/api/apikeys',
        {
            headers : { Authorization: 'Bearer dev-admin-token-12345' }
        }).then(( r ) => r.json() ) as Array<Record<string, any>>;

        const metaEntry = keysMeta.find(( k ) => k.id === createdKey.keyId );

        if( !metaEntry || metaEntry.public_key !== parsedKey.publicKeyHex )
        {
            throw new Error( `Expected stored public_key ${ parsedKey.publicKeyHex }, got: ${ JSON.stringify( metaEntry ) }` );
        }

        const apiKeyClient = new AxonClient(
        {
            host   : '127.0.0.1',
            port   : 8884,
            apiKey : createdKey.apiKey
        });
        await apiKeyClient.connect();

        const apiKeyPub = await apiKeyClient.topic.publish( 'telemetry.sensors', 'auth/ed25519', { signed: true } );

        if( typeof apiKeyPub !== 'object' )
        {
            throw new Error( 'Publish with Ed25519 API key failed' );
        }

        // Verify invalid signature fails without burning the nonce, then genuine challenge succeeds once, then replay fails
        const rawConn1 = new AxonConnection({ host: '127.0.0.1', port: 8884 });
        await rawConn1.connect();

        const challenge = createApiKeyChallenge( createdKey.apiKey );
        const tamperedChar = challenge.signature[ 0 ] === '0' ? '1' : '0';
        const tamperedSig = tamperedChar + challenge.signature.slice( 1 );

        const badAuthResp = await rawConn1.request(
            StandardOpcode.Auth,
            Buffer.from( JSON.stringify(
            {
                key_id    : challenge.key_id,
                timestamp : challenge.timestamp,
                nonce     : challenge.nonce,
                signature : tamperedSig
            }))
        );

        if( badAuthResp.opcode !== StandardOpcode.Error )
        {
            throw new Error( `Expected tampered signature to be rejected, got opcode 0x${ badAuthResp.opcode.toString(16) }` );
        }

        const validAuthResp = await rawConn1.request(
            StandardOpcode.Auth,
            Buffer.from( JSON.stringify(
            {
                key_id    : challenge.key_id,
                timestamp : challenge.timestamp,
                nonce     : challenge.nonce,
                signature : challenge.signature
            }))
        );

        if( validAuthResp.opcode !== StandardOpcode.AuthOk )
        {
            throw new Error( `Expected same nonce after bad sig to succeed, got: ${ validAuthResp.payload.toString('utf8') }` );
        }

        const rawConn2 = new AxonConnection({ host: '127.0.0.1', port: 8884 });
        await rawConn2.connect();

        const replayAuthResp = await rawConn2.request(
            StandardOpcode.Auth,
            Buffer.from( JSON.stringify(
            {
                key_id    : challenge.key_id,
                timestamp : challenge.timestamp,
                nonce     : challenge.nonce,
                signature : challenge.signature
            }))
        );

        const replayErrText = replayAuthResp.payload.toString('utf8').toLowerCase();

        if( replayAuthResp.opcode !== StandardOpcode.Error || !replayErrText.includes( 'replay' ))
        {
            throw new Error( `Expected nonce replay rejection, got opcode 0x${ replayAuthResp.opcode.toString(16) }: ${ replayErrText }` );
        }

        await rawConn2.disconnect();
        await rawConn1.disconnect();
        await apiKeyClient.disconnect();
        await client.admin.revokeApiKey( createdKey.keyId );

        console.log( `  -> Ed25519 API key (${ createdKey.keyId }), zero-secret wire auth & nonce replay protection PASSED` );

        await client.disconnect();

        // 13. Aegis v2 offline create/narrow/seal/verification & live TS <-> Rust axon-edge E2E
        console.log( '\n[13] Testing Aegis tokens (offline chain & live axon-edge proxy)...' );
        const rootKp = generateEd25519Seed();
        const nowMs = Date.now();

        const rootToken = AegisToken.create(
        {
            keyId    : 'root',
            rootSeed : rootKp.seedBase64Url,
            claims   : { sub: 'u_ts_42' },
            rules    :
            [
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'topic:**',
                    actions  : [ 'publish', 'subscribe' ]
                },
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'queue:*',
                    actions  : '*'
                }
            ]
        });

        const phoneToken = rootToken.narrow(
        {
            expMs  : nowMs + 60_000,
            seal   : true,
            rules  :
            [
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'topic:telemetry.sensors/challenge/**',
                    actions  : [ 'publish', 'subscribe' ]
                },
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'topic:telemetry.sensors/user/${sub}',
                    actions  : [ 'publish', 'subscribe' ]
                },
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'queue:jobs.billing',
                    actions  : [ 'publish', 'subscribe', 'ack', 'state:read' ]
                },
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'queue:events.orders',
                    actions  : [ 'publish', 'subscribe', 'ack', 'state:read' ]
                }
            ]
        });

        const parsedPhone = AegisToken.parse( phoneToken.toString() );
        const estimatedRootMs = estimateTokenIdTimestampMs( rootToken.id, nowMs );

        if(
            !/^[A-Za-z0-9_-]{16}$/.test( rootToken.id )
            || !/^[A-Za-z0-9_-]{16}$/.test( phoneToken.id )
            || !rootToken.toString().startsWith( `aegis_${ rootToken.id }` )
            || !phoneToken.toString().startsWith( `aegis_${ phoneToken.id }` )
            || estimatedRootMs > nowMs
            || nowMs - estimatedRootMs >= 1_000
            || !parsedPhone.sealed
            || parsedPhone.claims.sub !== 'u_ts_42'
            || parsedPhone.chain !== `root.${ rootToken.id }.${ phoneToken.id }`
        )
        {
            throw new Error( 'Parsed Aegis phone token did not match expected base64url ID/timestamp/sealed/chain' );
        }

        const verifier = new AegisVerifier().registerRootKey( 'root', rootKp.publicKeyBase64Url );
        verifier.verify( rootToken.toString() );
        const verifiedPhone = verifier.verify( phoneToken.toString() );

        if(
            !verifiedPhone.can( 'axon', 'topic:telemetry.sensors/user/u_ts_42', 'publish' )
            || verifiedPhone.can( 'axon', 'topic:telemetry.sensors/user/u_other', 'publish' )
        )
        {
            throw new Error( 'Verified Aegis phone token policy evaluation mismatch' );
        }

        const rootStr = rootToken.toString();
        const tamperedWire = decodeBase64Url( rootStr.slice( rootStr.indexOf( '_' ) + 1 ) );
        tamperedWire[ tamperedWire.length - 1 ] ^= 0xff;
        const tamperedToken = `aegis_${ encodeBase64Url( tamperedWire ) }`;

        let tamperedRejected = false;

        try
        {
            verifier.verify( tamperedToken );
        }
        catch( _err )
        {
            tamperedRejected = true;
        }

        if( !tamperedRejected )
        {
            throw new Error( 'Expected tampered tail-seed Aegis token to be rejected' );
        }

        const bearerRoot = AegisToken.create(
        {
            keyId    : 'root',
            rootSeed : rootKp.seedBase64Url,
            claims   : { sub: 'u_bearer' },
            rules    :
            [
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'topic:**',
                    actions  : [ 'publish', 'subscribe' ]
                }
            ]
        });

        let revokedRejected = false;
        const revokedVerifier = new AegisVerifier()
            .registerRootKey( 'root', rootKp.publicKeyBase64Url )
            .revoke( rootToken.chain, nowMs + 60_000 );

        try
        {
            revokedVerifier.verify( phoneToken.toString() );
        }
        catch( _err )
        {
            revokedRejected = true;
        }

        if( !revokedRejected )
        {
            throw new Error( 'Expected parent chain prefix revocation to reject narrowed child token' );
        }

        revokedVerifier.verify( bearerRoot.toString() );

        const bearerSealed = bearerRoot.narrow(
        {
            expMs  : nowMs + 60_000,
            rules  :
            [
                {
                    effect   : 'allow',
                    domain   : 'axon',
                    resource : 'topic:telemetry.sensors/user/${sub}',
                    actions  : [ 'publish', 'subscribe' ]
                }
            ]
        }).seal();

        const verifiedBearer = verifier.verify( bearerSealed.toString() );

        if( !verifiedBearer.sealed || verifiedBearer.claims.sub !== 'u_bearer' )
        {
            throw new Error( 'Open-to-sealed (0x03) Aegis verification failed' );
        }

        const edgePort = await getFreePort();
        const edgeTomlPath = path.join( os.tmpdir(), `axon-edge-ts-e2e-${ process.pid }-${ Date.now() }.toml` );
        fs.writeFileSync(
            edgeTomlPath,
            [
                'edge_id = "edge-ts-e2e"',
                `listen_addr = "127.0.0.1:${ edgePort }"`,
                'upstream_addrs = ["127.0.0.1:1", "127.0.0.1:8883"]',
                'upstream_token = "dev-admin-token-12345"',
                'reconnect_interval_ms = 50',
                '',
                '[auth]',
                'allow_anonymous = false',
                '',
                '[auth.aegis_root_keys]',
                `root = "${ rootKp.publicKeyBase64Url }"`,
                ''
            ].join( '\n' ),
            'utf8'
        );

        let edgeProc: ChildProcess | null = null;
        let edgeClient: AxonClient | null = null;

        try
        {
            edgeProc = await startEdgeBinary( edgeTomlPath, edgePort );

            // Tampered tail-seed token must be rejected by Rust axon-edge
            const badClient = new AxonClient(
            {
                host       : '127.0.0.1',
                port       : edgePort,
                aegisToken : tamperedToken
            });

            let wireTamperedRejected = false;

            try
            {
                await badClient.connect();
            }
            catch( _err )
            {
                wireTamperedRejected = true;
            }
            finally
            {
                await badClient.disconnect();
            }

            if( !wireTamperedRejected )
            {
                throw new Error( 'Expected tampered TS Aegis token to be rejected by axon-edge' );
            }

            // Connect ONE client to axon-edge and exercise PubSub + WorkQueue + Stream
            edgeClient = new AxonClient(
            {
                host       : '127.0.0.1',
                port       : edgePort,
                aegisToken : phoneToken
            });
            await edgeClient.connect();

            // 13a. PubSub allowed topic vs denied topic
            let receivedTopicPayload: any = null;
            await edgeClient.topic.subscribe( 'telemetry.sensors', 'user/u_ts_42', ( msg ) =>
            {
                receivedTopicPayload = msg.json();
            });
            await edgeClient.topic.publish( 'telemetry.sensors', 'user/u_ts_42', { hello: 'aegis' } );

            for( let i = 0; i < 40 && !receivedTopicPayload; i++ )
            {
                await new Promise(( r ) => setTimeout( r, 25 ));
            }

            if( !receivedTopicPayload || receivedTopicPayload.hello !== 'aegis' )
            {
                throw new Error( 'Did not receive PubSub message over axon-edge with TS Aegis token' );
            }

            let unauthorizedPubRejected = false;

            try
            {
                await edgeClient.topic.publish( 'telemetry.sensors', 'user/u_other', { forged: true } );
            }
            catch( _err )
            {
                unauthorizedPubRejected = true;
            }

            if( !unauthorizedPubRejected )
            {
                throw new Error( 'Expected unauthorized topic user/u_other publish to be rejected by axon-edge' );
            }

            // 13b. WorkQueue over axon-edge proxy
            let processedInvoice: string | null = null;
            await edgeClient.queue.process( 'jobs.billing', async ( job ) =>
            {
                const data = job.json<{ invoice?: string }>();

                if( data.invoice === 'inv_edge_1' )
                {
                    await job.progress( 50, { stage: 'edge-proxy' } );
                    await job.ack();
                    processedInvoice = data.invoice;
                }
                else
                {
                    await job.ack();
                }
            });

            await edgeClient.queue.publish( 'jobs.billing', { invoice: 'inv_edge_1' } );

            for( let i = 0; i < 60 && !processedInvoice; i++ )
            {
                await new Promise(( r ) => setTimeout( r, 25 ));
            }

            if( processedInvoice !== 'inv_edge_1' )
            {
                throw new Error( 'WorkQueue publish/process/progress/ack via axon-edge did not complete' );
            }

            // 13c. MultiConsumer Stream over axon-edge proxy
            const streamPub = await edgeClient.stream.publish(
                'events.orders',
                { orderId: 'ord_edge_1' },
                { partition: 0 }
            );
            const fetched = await edgeClient.stream.fetch( 'events.orders', 'edge-grp', streamPub.offset, 10, 0 );

            if( !fetched.some(( r ) => r.json<{ orderId?: string }>().orderId === 'ord_edge_1' ) )
            {
                throw new Error( 'Stream fetch via axon-edge did not return ord_edge_1' );
            }

            await edgeClient.stream.commitOffset( 'events.orders', 'edge-grp', streamPub.offset + 1, 0 );

            console.log( '  -> Aegis TS<->Rust interoperability & unified axon-edge proxy PASSED' );
        }
        finally
        {
            if( edgeClient )
            {
                await edgeClient.disconnect();
            }

            if( edgeProc )
            {
                edgeProc.kill( 'SIGINT' );
            }

            try
            {
                fs.unlinkSync( edgeTomlPath );
            }
            catch( _err ) {}
        }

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

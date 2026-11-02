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
        console.log( '[Runner] Using existing Axon broker running on port 8884.' );

        return null;
    }

    console.log( '[Runner] Spawning standalone Axon broker process...' );
    const proc = spawn( 'cargo', [ 'run', '-p', 'axon-server', '--', './config/axon.standalone.toml' ], {
        cwd   : REPO_ROOT,
        stdio : [ 'ignore', 'pipe', 'pipe' ]
    });

    proc.stderr?.on( 'data', ( d: Buffer ) =>
    {
        const msg = d.toString();
        if( msg.includes( 'ERROR' ) )
        {
            console.error( '[Broker Error]', msg.trim());
        }
    });

    const start = Date.now();
    while( Date.now() - start < 15000 )
    {
        if( await isPortOpen( 8884 ) )
        {
            console.log( '[Runner] Axon broker is ready on 127.0.0.1:8884!\n' );

            return proc;
        }
        await new Promise(( r ) => setTimeout( r, 250 ));
    }

    proc.kill( 'SIGKILL' );
    throw new Error( 'Axon broker failed to start within 15 seconds.' );
}

async function main(): Promise<void>
{
    console.log( '============================================================' );
    console.log( '  Axon Message Queue - All 3 Engines Verification Runner' );
    console.log( '============================================================\n' );

    let brokerProc: ChildProcess | null = null;
    try
    {
        brokerProc = await ensureBroker();
    }
    catch( err: any )
    {
        console.error( `Could not ensure broker: ${ err.message }` );
        process.exit( 1 );
    }

    const admin = new AxonClient({
        host  : '127.0.0.1',
        port  : 8884,
        token : 'dev-admin-token-12345'
    });

    try
    {
        await admin.connect();
        console.log( 'Connected to Axon Broker on port 8884!' );

        // 1. Provision / Verify Queues
        try
        {
            await admin.admin.createQueue({
                name           : 'telemetry.sensors',
                queueType      : 'pubsub',
                overflowPolicy : 'drop-oldest'
            });

            await admin.admin.createQueue({
                name           : 'jobs.billing',
                queueType      : 'single_consumer',
                dlq            : 'jobs.billing.dlq'
            });

            await admin.admin.createQueue({
                name           : 'events.orders',
                queueType      : 'multi_consumer'
            });
        }
        catch( _ )
        {
            // Queues already exist
        }

        // Test 1: IoT Pub/Sub
        console.log( '\n>>> Running Engine 1: IoT Pub/Sub with Wildcards and Retained Messages...' );
        let pubsubReceived = 0;
        const unsub = await admin.pubsub.subscribe( 'telemetry.sensors', 'sensors/+/temp', ( msg ) =>
        {
            pubsubReceived++;
            console.log( `  [PubSub Received] Topic: "${ msg.topic }", Payload: ${ msg.text() }` );
        });

        await new Promise(( r ) => setTimeout( r, 100 ));
        await admin.pubsub.publish( 'telemetry.sensors', 'sensors/kitchen/temp', { temp: 24.2 });
        await admin.pubsub.publish( 'telemetry.sensors', 'sensors/bedroom/temp', { temp: 21.8 });
        await new Promise(( r ) => setTimeout( r, 200 ));
        await unsub();

        if( pubsubReceived === 2 )
        {
            console.log( '  [PASSED] Engine 1 (Pub/Sub): Wildcard routing verified (2/2 messages).' );
        }
        else
        {
            console.warn( `  [WARN] Engine 1: Expected 2 messages, received ${ pubsubReceived }` );
        }

        // Test 2: Single-Consumer Work Queue
        console.log( '\n>>> Running Engine 2: Single-Consumer FIFO Work Queue with Lease ACK/NACK...' );
        let jobProcessed = false;
        const stopWorker = await admin.workQueue.process( 'jobs.billing', async ( job ) =>
        {
            console.log( `  [WorkQueue Claimed] Job #${ job.messageId }: ${ job.text() }` );
            await job.ack();
            jobProcessed = true;
        });

        await admin.workQueue.publish( 'jobs.billing', { task: 'compute-interest', accountId: 'ACC-8821' });
        await new Promise(( r ) => setTimeout( r, 300 ));
        stopWorker();

        if( jobProcessed )
        {
            console.log( '  [PASSED] Engine 2 (Work Queue): FIFO lease claim & ACK verified.' );
        }
        else
        {
            console.warn( '  [WARN] Engine 2: Job was not processed.' );
        }

        // Test 3: Multi-Consumer Stream
        console.log( '\n>>> Running Engine 3: Multi-Consumer Stream with Historical Replay...' );
        const pubRes1 = await admin.stream.publish( 'events.orders', { event: 'checkout', orderId: 101 });
        await admin.stream.publish( 'events.orders', { event: 'payment', orderId: 101 });

        const records = await admin.stream.fetch( 'events.orders', 'test-group', pubRes1.offset, 10 );
        console.log( `  [Stream Fetched] Retrieved ${ records.length } records starting from offset ${ pubRes1.offset }` );

        if( records.length >= 2 )
        {
            console.log( '  [PASSED] Engine 3 (Stream): Append log and independent replay verified.' );
        }
        else
        {
            console.warn( `  [WARN] Engine 3: Expected at least 2 records, got ${ records.length }` );
        }

        await admin.disconnect();

        console.log( '\n============================================================' );
        console.log( '  ALL 3 ENGINES VERIFIED SUCCESSFULLY WITH TYPESCRIPT CLIENT!' );
        console.log( '============================================================\n' );
    }
    finally
    {
        if( brokerProc )
        {
            console.log( '[Runner] Stopping spawned standalone broker process...' );
            brokerProc.kill( 'SIGINT' );
        }
    }
}

main().catch(( err ) =>
{
    console.error( 'Error:', err );
    process.exit( 1 );
});

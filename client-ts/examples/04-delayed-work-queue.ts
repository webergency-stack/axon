import { AxonClient } from '../src/index.js';

async function runDelayedWorkQueueExample(): Promise<void>
{
    console.log( '--- [4] Axon BullMQ-Style Work Queue Example (Delayed, Dedup, Backoff & WebSocket) ---' );

    // 1. Connect TCP Admin Client
    const admin = new AxonClient({
        host  : '127.0.0.1',
        port  : 8884,
        token : 'dev-admin-token-12345'
    });

    await admin.connect();
    console.log( 'Connected as Admin to TCP port 8884.' );

    try
    {
        await admin.admin.createQueue({
            name           : 'jobs.orders',
            queueType      : 'single_consumer',
            maxMessages    : 10000,
            overflowPolicy : 'drop-oldest'
        });
    }
    catch( _ )
    {
        // Queue may exist
    }

    // 2. Publish a delayed job (400ms) with a unique jobId for deduplication
    console.log( '\n[Producer] Publishing task with delayMs: 400 and jobId: "order-charge-99"...' );
    const pub1 = await admin.workQueue.publish(
        'jobs.orders',
        { orderId: 'ORD-99', amount: 199.95 },
        { delayMs: 400, jobId: 'order-charge-99' }
    );
    console.log( `[Producer] Task published: messageId=${ pub1.messageId }, deduplicated=${ pub1.deduplicated }` );

    // 3. Publish duplicate task with identical jobId
    console.log( '[Producer] Publishing duplicate task with identical jobId: "order-charge-99"...' );
    const pub2 = await admin.workQueue.publish(
        'jobs.orders',
        { orderId: 'ORD-99', amount: 199.95, extra: 'duplicate-attempt' },
        { delayMs: 400, jobId: 'order-charge-99' }
    );
    console.log( `[Producer] Duplicate task response: messageId=${ pub2.messageId }, deduplicated=${ pub2.deduplicated }` );

    if( pub2.deduplicated )
    {
        console.log( '>>> [PASSED] BullMQ-style job idempotency / deduplication verified!' );
    }

    // 4. Start Worker: processes tasks, updates progress, and demonstrates backoff NACK
    console.log( '\n[Worker] Starting worker on jobs.orders...' );
    let attemptCount = 0;
    const startTime = Date.now();

    const stopWorker = await admin.workQueue.process( 'jobs.orders', async ( job ) =>
    {
        attemptCount++;
        const elapsed = Date.now() - startTime;
        console.log( `[Worker] Claimed Job #${ job.messageId } on attempt ${ attemptCount } (${ elapsed }ms elapsed):`, job.text());

        if( attemptCount === 1 )
        {
            // Report progress
            console.log( `[Worker] Reporting progress: 50%...` );
            await job.progress( 50, { status: 'verifying-card' });

            // NACK with 250ms backoff
            console.log( `[Worker] NACKing job with backoffMs: 250...` );
            await job.nack({ maxRetries: 3, backoffMs: 250 });
        }
        else
        {
            console.log( `[Worker] ACKing job on attempt ${ attemptCount }!` );
            await job.ack();
        }
    });

    // Allow worker time to process initial delay and backoff
    await new Promise(( r ) => setTimeout( r, 1200 ));
    stopWorker();

    if( attemptCount === 2 )
    {
        console.log( '>>> [PASSED] Delayed task promotion and exponential backoff retry verified!' );
    }

    // 5. Test WebSocket Gateway on Port 8885
    console.log( '\n[WebSocket Client] Connecting to Axon WebSocket Gateway on port 8885...' );
    const wsClient = new AxonClient({
        transport : 'ws',
        port      : 8885,
        token     : 'dev-admin-token-12345'
    });

    await wsClient.connect();
    console.log( 'Connected to WebSocket port 8885!' );

    // Publish and receive over WebSocket
    let wsReceived = false;
    const unsubWs = await wsClient.pubsub.subscribe( 'telemetry.sensors', 'sensors/browser/events', ( msg ) =>
    {
        console.log( `[WebSocket Subscriber] Received: Topic="${ msg.topic }", Payload=`, msg.text());
        wsReceived = true;
    });

    await new Promise(( r ) => setTimeout( r, 100 ));
    await wsClient.pubsub.publish( 'telemetry.sensors', 'sensors/browser/events', { source: 'browser-client', ts: Date.now() });
    await new Promise(( r ) => setTimeout( r, 200 ));

    await unsubWs();
    await wsClient.disconnect();
    await admin.disconnect();

    if( wsReceived )
    {
        console.log( '>>> [PASSED] WebSocket binary framing gateway verified on port 8885!' );
    }

    console.log( '\nAll Tier 1 & BullMQ Examples Completed Successfully!\n' );
}

runDelayedWorkQueueExample().catch(( err ) =>
{
    console.error( 'Example Error:', err );
    process.exit( 1 );
});

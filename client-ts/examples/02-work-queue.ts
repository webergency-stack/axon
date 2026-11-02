import { AxonClient } from '../src/index.js';

async function runWorkQueueExample(): Promise<void>
{
    console.log( '--- [2] Axon Single-Consumer Work Queue Example (RabbitMQ Style) ---' );

    // Admin creates or verifies jobs.billing queue
    const admin = new AxonClient({
        host  : '127.0.0.1',
        port  : 8884,
        token : 'dev-admin-token-12345'
    });

    await admin.connect();
    console.log( 'Connected as Admin. Provisioning jobs.billing with companion DLQ...' );

    try
    {
        await admin.admin.createQueue({
            name           : 'jobs.billing',
            queueType      : 'single_consumer',
            maxMessages    : 10000,
            overflowPolicy : 'reject-publish',
            dlq            : 'jobs.billing.dlq',
            storageTier    : 'disk'
        });
    }
    catch( _ )
    {
        // Queue may already exist from config
    }

    // 1. Worker Alpha: process jobs and ACK
    const workerAlpha = new AxonClient({
        host    : '127.0.0.1',
        port    : 8884,
        token   : 'worker-billing-token-abcde',
        subject : 'worker-alpha'
    });

    await workerAlpha.connect();

    console.log( 'Worker Alpha listening for jobs on jobs.billing...' );
    const stopWorker = await workerAlpha.workQueue.process( 'jobs.billing', async ( job ) =>
    {
        console.log( `[Worker Alpha] Claimed Job #${ job.messageId }:`, job.text());
        const data = job.json<{ invoiceId: string, shouldFail?: boolean }>();

        if( data.shouldFail )
        {
            console.log( `[Worker Alpha] NACKing poisoned job #${ job.messageId } (will retry or dead-letter)...` );
            await job.nack( 2 ); // max_retries = 2
        }
        else
        {
            console.log( `[Worker Alpha] ACKing successful job #${ job.messageId } (invoice: ${ data.invoiceId })` );
            await job.ack();
        }
    });

    // 2. Publish 2 valid jobs and 1 poisoned job
    console.log( 'Publishing 3 tasks to jobs.billing...' );
    await admin.workQueue.publish( 'jobs.billing', { invoiceId: 'INV-1001', amount: 150.0 });
    await admin.workQueue.publish( 'jobs.billing', { invoiceId: 'INV-1002', amount: 280.5 });
    await admin.workQueue.publish( 'jobs.billing', { invoiceId: 'INV-FAIL-99', shouldFail: true });

    // Allow worker to claim, process, and retry
    await new Promise(( r ) => setTimeout( r, 500 ));

    // 3. Connect DLQ Inspector to check if poisoned job landed in jobs.billing.dlq
    console.log( 'Connecting DLQ Inspector to jobs.billing.dlq...' );
    const dlqInspector = new AxonClient({
        host    : '127.0.0.1',
        port    : 8884,
        token   : 'worker-billing-token-abcde',
        subject : 'dlq-inspector'
    });

    await dlqInspector.connect();

    const stopDlq = await dlqInspector.workQueue.process( 'jobs.billing.dlq', async ( dlqJob ) =>
    {
        console.log( `[DLQ Inspector] Captured Dead-Lettered Job #${ dlqJob.messageId }:`, dlqJob.text());
        await dlqJob.ack();
    });

    await new Promise(( r ) => setTimeout( r, 500 ));

    stopWorker();
    stopDlq();

    await workerAlpha.disconnect();
    await dlqInspector.disconnect();
    await admin.disconnect();

    console.log( 'Work Queue Example Complete!\n' );
}

runWorkQueueExample().catch(( err ) =>
{
    console.error( 'Work Queue Example Error:', err );
});

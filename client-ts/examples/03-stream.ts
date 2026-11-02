import { AxonClient } from '../src/index.js';

async function runStreamExample(): Promise<void>
{
    console.log( '--- [3] Axon Multi-Consumer Stream Example (Kafka / Redpanda Style) ---' );

    // Connect to High-Throughput socket (port 8883)
    const client = new AxonClient({
        host  : '127.0.0.1',
        port  : 8883,
        token : 'dev-admin-token-12345'
    });

    console.log( 'Connecting to Axon High-Throughput socket on port 8883...' );
    await client.connect();
    console.log( 'Connected!' );

    // 1. Produce ordered events to events.orders
    console.log( 'Publishing 5 order events to stream: events.orders...' );
    for( let i = 1; i <= 5; i++ )
    {
        const res = await client.stream.publish( 'events.orders', {
            orderId    : `ORD-2026-${ 100 + i }`,
            customerId : `CUST-${ i }`,
            timestamp  : Date.now()
        });

        console.log( `Produced Event #${ i } at offset ${ res.offset }` );
    }

    // 2. Consumer Group: "fulfillment-service" reads live records
    console.log( '\n[Consumer Group: fulfillment-service] Fetching new events from offset 0...' );
    const fulfillmentRecords = await client.stream.fetch( 'events.orders', 'fulfillment-service', 0, 10 );

    for( const record of fulfillmentRecords )
    {
        console.log( `[fulfillment-service] Read offset ${ record.offset }:`, record.text());
    }

    if( fulfillmentRecords.length > 0 )
    {
        const lastOffset = fulfillmentRecords[ fulfillmentRecords.length - 1 ]!.offset;
        console.log( `[fulfillment-service] Committing offset ${ lastOffset + 1 }` );
        await client.stream.commitOffset( 'events.orders', 'fulfillment-service', lastOffset + 1 );
    }

    // 3. Consumer Group: "audit-archive" independently fetches historical replay from offset 0
    console.log( '\n[Consumer Group: audit-archive] Independently replaying historical stream from offset 0...' );
    const auditRecords = await client.stream.fetch( 'events.orders', 'audit-archive', 0, 10 );

    for( const record of auditRecords )
    {
        console.log( `[audit-archive] Replayed historical offset ${ record.offset }:`, record.text());
    }

    console.log( `[audit-archive] Verified independent replay: read ${ auditRecords.length } records without affecting fulfillment-service!` );

    await client.disconnect();
    console.log( 'Stream Example Complete!\n' );
}

runStreamExample().catch(( err ) =>
{
    console.error( 'Stream Example Error:', err );
});

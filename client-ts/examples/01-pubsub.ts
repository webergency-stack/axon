import { AxonClient } from '../src/index.js';

async function runPubSubExample(): Promise<void>
{
    console.log( '--- [1] Axon IoT Pub/Sub Example (EMQX / MQTT Style) ---' );

    const client = new AxonClient({
        host    : '127.0.0.1',
        port    : 8884,
        token   : 'sensor-iot-token-67890',
        subject : 'sensor-gateway-alpha',
        graceMs : 60000
    });

    console.log( 'Connecting to Axon Low-Bandwidth socket on port 8884...' );
    await client.connect();
    console.log( `Connected! Session ID: ${ client.connection.authResult?.sessionId }, Epoch: ${ client.connection.authResult?.epoch }` );

    // 1. Subscribe to single-level wildcard: sensors/+/temperature
    console.log( 'Subscribing to: telemetry.sensors with pattern: sensors/+/temperature' );
    const unsubscribeWildcard = await client.pubsub.subscribe(
        'telemetry.sensors',
        'sensors/+/temperature',
        ( msg ) =>
        {
            console.log( `[+] Wildcard Match -> Topic: "${ msg.topic }", Payload:`, msg.text(), msg.retained ? '(RETAINED)' : '' );
        }
    );

    // 2. Subscribe to multi-level wildcard: sensors/#
    console.log( 'Subscribing to: telemetry.sensors with pattern: sensors/#' );
    const unsubscribeAll = await client.pubsub.subscribe(
        'telemetry.sensors',
        'sensors/#',
        ( msg ) =>
        {
            console.log( `[#] Catch-All Match -> Topic: "${ msg.topic }", Payload:`, msg.text());
        }
    );

    // Give subscriptions a moment to establish
    await new Promise(( r ) => setTimeout( r, 100 ));

    // 3. Publish messages matching the topics
    console.log( 'Publishing live messages...' );
    await client.pubsub.publish( 'telemetry.sensors', 'sensors/kitchen/temperature', { degrees: 22.5, unit: 'C' });
    await client.pubsub.publish( 'telemetry.sensors', 'sensors/living-room/temperature', { degrees: 21.0, unit: 'C' });
    await client.pubsub.publish( 'telemetry.sensors', 'sensors/garden/soil-moisture', { moisture: 68, unit: '%' });

    // 4. Publish a retained message
    console.log( 'Publishing RETAINED message to: sensors/system/status...' );
    await client.pubsub.publish(
        'telemetry.sensors',
        'sensors/system/status',
        { status: 'online', uptimeSeconds: 3600 },
        { retain: true }
    );

    await new Promise(( r ) => setTimeout( r, 300 ));

    // 5. Late subscriber receives retained message immediately
    console.log( 'Connecting a late subscriber to sensors/system/status...' );
    const unsubscribeLate = await client.pubsub.subscribe(
        'telemetry.sensors',
        'sensors/system/status',
        ( msg ) =>
        {
            console.log( `[Late Subscriber] Received retained message: "${ msg.text() }" (retained: ${ msg.retained })` );
        }
    );

    await new Promise(( r ) => setTimeout( r, 300 ));

    await unsubscribeWildcard();
    await unsubscribeAll();
    await unsubscribeLate();

    await client.disconnect();
    console.log( 'Pub/Sub Example Complete!\n' );
}

runPubSubExample().catch(( err ) =>
{
    console.error( 'Pub/Sub Example Error:', err );
});

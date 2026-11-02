import { AxonConnection } from './connection.js';
import { FrameFlags, StandardFrame, StandardOpcode } from './protocol.js';

export type PubSubMessage =
{
    queue     : string
    topic     : string
    payload   : Buffer
    retained  : boolean
    text      : () => string
    json      : <T>() => T
}

export type PubSubHandler = ( message: PubSubMessage ) => void;

export type PublishOptions =
{
    retain  ?: boolean
    quorum  ?: boolean
}

export function matchesTopic( pattern: string, topic: string ): boolean
{
    if( pattern === '#' || pattern === topic ){ return true }

    const pSegs = pattern.split( '/' );
    const tSegs = topic.split( '/' );

    function match( p: string[], t: string[] ): boolean
    {
        if( p.length === 0 ){ return t.length === 0 }
        if( p[ 0 ] === '#' ){ return true }
        if( t.length === 0 ){ return false }
        if( p[ 0 ] === '+' || p[ 0 ] === t[ 0 ] )
        {
            return match( p.slice( 1 ), t.slice( 1 ));
        }

        return false;
    }

    return match( pSegs, tSegs );
}

export class AxonPubSub
{
    #connection   : AxonConnection;
    #handlers     : Map<string, Set<PubSubHandler>> = new Map();
    #unsubscribe  : (() => void) | null = null;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
        this.#listenDeliveries();
    }

    async publish
    (
        queue    : string,
        topic    : string,
        payload  : Buffer | string | Record<string, any>,
        options  : PublishOptions = {}
    ): Promise<{ offset?: number }>
    {
        let dataBuf: Buffer;
        if( Buffer.isBuffer( payload ))
        {
            dataBuf = payload;
        }
        else if( typeof payload === 'string' )
        {
            dataBuf = Buffer.from( payload, 'utf8' );
        }
        else
        {
            dataBuf = Buffer.from( JSON.stringify( payload ));
        }

        // Binary framing: [queue_len: u16 BE][queue][topic_len: u16 BE][topic][data]
        const qBuf = Buffer.from( queue, 'utf8' );
        const tBuf = Buffer.from( topic, 'utf8' );
        const header = Buffer.allocUnsafe( 4 + qBuf.length + tBuf.length );

        header.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( header, 2 );

        const tOffset = 2 + qBuf.length;
        header.writeUInt16BE( tBuf.length, tOffset );
        tBuf.copy( header, tOffset + 2 );

        const body = Buffer.concat([ header, dataBuf ]);

        let flags = 0;
        if( options.retain ){ flags |= FrameFlags.RETAIN }
        if( options.quorum !== false ){ flags |= FrameFlags.ACK_QUORUM }

        const resp = await this.#connection.request( StandardOpcode.Publish, body, flags );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        try
        {
            const json = JSON.parse( resp.payload.toString( 'utf8' ));

            return { offset: json.offset };
        }
        catch( _ )
        {
            return {};
        }
    }

    async subscribe( queue: string, pattern: string, handler: PubSubHandler ): Promise<() => Promise<void>>
    {
        const key = `${ queue }:${ pattern }`;

        let set = this.#handlers.get( key );
        const isNew = !set;

        if( !set )
        {
            set = new Set();
            this.#handlers.set( key, set );
        }

        set.add( handler );

        if( isNew )
        {
            // Send SUBSCRIBE frame to broker
            const qBuf = Buffer.from( queue, 'utf8' );
            const pBuf = Buffer.from( pattern, 'utf8' );
            const body = Buffer.allocUnsafe( 4 + qBuf.length + pBuf.length );

            body.writeUInt16BE( qBuf.length, 0 );
            qBuf.copy( body, 2 );

            const pOffset = 2 + qBuf.length;
            body.writeUInt16BE( pBuf.length, pOffset );
            pBuf.copy( body, pOffset + 2 );

            try
            {
                const resp = await this.#connection.request( StandardOpcode.Subscribe, body );
                if( resp.opcode === StandardOpcode.Error )
                {
                    this.#handlers.delete( key );
                    throw new Error( `Subscribe error: ${ resp.payload.toString( 'utf8' ) }` );
                }
            }
            catch( err )
            {
                this.#handlers.delete( key );
                throw err;
            }
        }

        return async () =>
        {
            set.delete( handler );
            if( set.size === 0 )
            {
                this.#handlers.delete( key );
            }
        };
    }

    #listenDeliveries(): void
    {
        if( this.#unsubscribe ){ return }

        this.#unsubscribe = this.#connection.onDeliver(( frame: StandardFrame ) =>
        {
            if( frame.opcode !== StandardOpcode.Deliver || frame.payload.length < 4 ){ return }

            try
            {
                const qLen = frame.payload.readUInt16BE( 0 );
                if( frame.payload.length < 2 + qLen + 2 ){ return }

                const queue = frame.payload.subarray( 2, 2 + qLen ).toString( 'utf8' );
                const tOffset = 2 + qLen;
                const tLen = frame.payload.readUInt16BE( tOffset );
                if( frame.payload.length < tOffset + 2 + tLen ){ return }

                const topic = frame.payload.subarray( tOffset + 2, tOffset + 2 + tLen ).toString( 'utf8' );
                const data = frame.payload.subarray( tOffset + 2 + tLen );
                const retained = ( frame.flags & FrameFlags.RETAIN ) !== 0;

                const message: PubSubMessage = {
                    queue,
                    topic,
                    payload  : Buffer.from( data ),
                    retained,
                    text     : () => data.toString( 'utf8' ),
                    json     : <T>() => JSON.parse( data.toString( 'utf8' ))
                };

                for( const [ key, set ] of this.#handlers )
                {
                    const [ q, pattern ] = key.split( ':' );
                    if( q === queue && pattern && matchesTopic( pattern, topic ))
                    {
                        for( const handler of set )
                        {
                            handler( message );
                        }
                    }
                }
            }
            catch( err )
            {
                console.error( '[AxonPubSub] Delivery dispatch error:', err );
            }
        });
    }
}

import { AxonConnection } from './connection.js';
import { FrameFlags, StandardFrame, StandardOpcode } from './protocol.js';

export type WorkJob =
{
    queue      : string
    messageId  : bigint
    payload    : Buffer
    text       : () => string
    json       : <T>() => T
    ack        : () => Promise<void>
    nack       : ( maxRetries?: number ) => Promise<void>
}

export type JobHandler = ( job: WorkJob ) => Promise<void> | void;

export class AxonWorkQueue
{
    #connection   : AxonConnection;
    #handlers     : Map<string, JobHandler> = new Map();
    #unsubscribe  : (() => void) | null = null;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
        this.#listenDeliveries();
    }

    async publish
    (
        queue    : string,
        payload  : Buffer | string | Record<string, any>
    ): Promise<void>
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

        // Binary framing for work queue publish: empty topic
        const qBuf = Buffer.from( queue, 'utf8' );
        const header = Buffer.allocUnsafe( 4 + qBuf.length );

        header.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( header, 2 );
        header.writeUInt16BE( 0, 2 + qBuf.length ); // topic_len = 0

        const body = Buffer.concat([ header, dataBuf ]);
        const resp = await this.#connection.request( StandardOpcode.Publish, body, FrameFlags.ACK_QUORUM );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Work queue publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async ack( queue: string, messageId: bigint | number ): Promise<void>
    {
        const qBuf = Buffer.from( queue, 'utf8' );
        const body = Buffer.allocUnsafe( 2 + qBuf.length + 8 );

        body.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( body, 2 );
        body.writeBigUInt64BE( BigInt( messageId ), 2 + qBuf.length );

        const resp = await this.#connection.request( StandardOpcode.Ack, body );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `ACK error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async nack( queue: string, messageId: bigint | number, maxRetries = 3 ): Promise<void>
    {
        const payloadJson = Buffer.from( JSON.stringify({
            queue,
            message_id  : Number( messageId ),
            max_retries : maxRetries
        }));

        const resp = await this.#connection.request( StandardOpcode.Nack, payloadJson );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `NACK error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async process( queue: string, handler: JobHandler ): Promise<() => void>
    {
        this.#handlers.set( queue, handler );

        // Send SUBSCRIBE frame to claim available work items
        const qBuf = Buffer.from( queue, 'utf8' );
        const body = Buffer.allocUnsafe( 4 + qBuf.length );

        body.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( body, 2 );
        body.writeUInt16BE( 0, 2 + qBuf.length ); // pattern_len = 0

        const resp = await this.#connection.request( StandardOpcode.Subscribe, body );
        if( resp.opcode === StandardOpcode.Error )
        {
            this.#handlers.delete( queue );
            throw new Error( `Process subscribe error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        return () =>
        {
            this.#handlers.delete( queue );
        };
    }

    #listenDeliveries(): void
    {
        if( this.#unsubscribe ){ return }

        this.#unsubscribe = this.#connection.onDeliver( async ( frame: StandardFrame ) =>
        {
            if( frame.opcode !== StandardOpcode.Deliver || frame.payload.length < 10 ){ return }

            try
            {
                const qLen = frame.payload.readUInt16BE( 0 );
                if( frame.payload.length < 2 + qLen + 8 ){ return }

                const queue = frame.payload.subarray( 2, 2 + qLen ).toString( 'utf8' );
                const mOffset = 2 + qLen;
                const messageId = frame.payload.readBigUInt64BE( mOffset );
                const data = frame.payload.subarray( mOffset + 8 );

                const handler = this.#handlers.get( queue );
                if( !handler ){ return }

                const job: WorkJob = {
                    queue,
                    messageId,
                    payload  : Buffer.from( data ),
                    text     : () => data.toString( 'utf8' ),
                    json     : <T>() => JSON.parse( data.toString( 'utf8' )),
                    ack      : async () => this.ack( queue, messageId ),
                    nack     : async ( maxRetries?: number ) => this.nack( queue, messageId, maxRetries )
                };

                try
                {
                    await handler( job );
                }
                catch( err )
                {
                    console.error( `[AxonWorkQueue] Job handler failed on message ${ messageId }:`, err );
                    await this.nack( queue, messageId );
                }
            }
            catch( err )
            {
                console.error( '[AxonWorkQueue] Deliver parse error:', err );
            }
        });
    }
}

import { AxonConnection } from './connection.js';
import { FrameFlags, StandardFrame, StandardOpcode } from './protocol.js';

export type WorkPublishOptions =
{
    delayMs   ?: number
    jobId     ?: string
    priority  ?: number
}

export type WorkPublishResult =
{
    messageId    : bigint
    deduplicated : boolean
}

export type NackOptions =
{
    maxRetries ?: number
    backoffMs  ?: number
}

export type WorkJob =
{
    queue     : string
    messageId : bigint
    payload   : Buffer
    text      : () => string
    json      : <T>() => T
    ack       : () => Promise<void>
    nack      : ( options?: NackOptions | number ) => Promise<void>
    progress  : ( pct: number, data?: any ) => Promise<void>
}

export type JobHandler = ( job: WorkJob ) => Promise<void> | void;

export class AxonWorkQueue
{
    #connection  : AxonConnection;
    #handlers    : Map<string, JobHandler> = new Map();
    #unsubscribe : (() => void) | null = null;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
        this.#listenDeliveries();
    }

    async publish
    (
        queue    : string,
        payload  : Buffer | string | Record<string, any>,
        options  ?: WorkPublishOptions
    ): Promise<WorkPublishResult>
    {
        let payloadData: any;
        if( Buffer.isBuffer( payload ))
        {
            payloadData = payload.toString( 'utf8' );
        }
        else if( typeof payload === 'string' )
        {
            payloadData = payload;
        }
        else
        {
            payloadData = payload;
        }

        const bodyObj: Record<string, any> = {
            queue,
            payload : payloadData
        };

        if( options?.delayMs !== undefined )
        {
            bodyObj[ 'delay_ms' ] = options.delayMs;
        }
        if( options?.jobId !== undefined )
        {
            bodyObj[ 'job_id' ] = options.jobId;
        }
        if( options?.priority !== undefined )
        {
            bodyObj[ 'priority' ] = options.priority;
        }

        const body = Buffer.from( JSON.stringify( bodyObj ));
        const resp = await this.#connection.request( StandardOpcode.Publish, body, FrameFlags.ACK_QUORUM );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Work queue publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const parsed = JSON.parse( resp.payload.toString( 'utf8' ));

        return {
            messageId    : BigInt( parsed.offset ?? 0 ),
            deduplicated : Boolean( parsed.deduplicated )
        };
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

    async nack
    (
        queue     : string,
        messageId : bigint | number,
        options   ?: NackOptions | number
    ): Promise<void>
    {
        let maxRetries = 3;
        let backoffMs: number | undefined;

        if( typeof options === 'number' )
        {
            maxRetries = options;
        }
        else if( options )
        {
            if( options.maxRetries !== undefined ){ maxRetries = options.maxRetries }
            if( options.backoffMs !== undefined ){ backoffMs = options.backoffMs }
        }

        const payloadObj: Record<string, any> = {
            queue,
            message_id  : Number( messageId ),
            max_retries : maxRetries
        };
        if( backoffMs !== undefined )
        {
            payloadObj[ 'backoff_ms' ] = backoffMs;
        }

        const payloadJson = Buffer.from( JSON.stringify( payloadObj ));
        const resp = await this.#connection.request( StandardOpcode.Nack, payloadJson );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `NACK error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }

    async updateProgress
    (
        queue     : string,
        messageId : bigint | number,
        progress  : number,
        data      ?: any
    ): Promise<void>
    {
        const payloadJson = Buffer.from( JSON.stringify({
            queue,
            message_id : Number( messageId ),
            progress,
            data
        }));

        const resp = await this.#connection.request( StandardOpcode.JobProgress, payloadJson );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `JobProgress error: ${ resp.payload.toString( 'utf8' ) }` );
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
                    nack     : async ( opts?: NackOptions | number ) => this.nack( queue, messageId, opts ),
                    progress : async ( pct: number, pData?: any ) => this.updateProgress( queue, messageId, pct, pData )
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

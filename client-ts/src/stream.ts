import { AxonConnection } from './connection.js';
import { FrameFlags, StandardOpcode } from './protocol.js';

export type StreamRecord =
{
    offset   : number
    payload  : Buffer
    text     : () => string
    json     : <T>() => T
}

export class AxonStream
{
    #connection: AxonConnection;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
    }

    async publish
    (
        queue    : string,
        payload  : Buffer | string | Record<string, any>
    ): Promise<{ offset: number }>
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

        // Binary framing for stream append: empty topic
        const qBuf = Buffer.from( queue, 'utf8' );
        const header = Buffer.allocUnsafe( 4 + qBuf.length );

        header.writeUInt16BE( qBuf.length, 0 );
        qBuf.copy( header, 2 );
        header.writeUInt16BE( 0, 2 + qBuf.length );

        const body = Buffer.concat([ header, dataBuf ]);
        const resp = await this.#connection.request( StandardOpcode.Publish, body, FrameFlags.ACK_QUORUM );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `Stream publish error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const json = JSON.parse( resp.payload.toString( 'utf8' ));

        return { offset: json.offset ?? 0 };
    }

    async fetch
    (
        queue     : string,
        groupId   : string,
        offset    : number,
        maxCount  = 100
    ): Promise<StreamRecord[]>
    {
        const payloadJson = Buffer.from( JSON.stringify({
            queue,
            group_id  : groupId,
            offset,
            max_count : maxCount
        }));

        const resp = await this.#connection.request( StandardOpcode.FetchOffset, payloadJson );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `FetchOffset error: ${ resp.payload.toString( 'utf8' ) }` );
        }

        const rawList = JSON.parse( resp.payload.toString( 'utf8' )) as Array<{
            offset   : number
            payload  : number[] | string
        }>;

        return rawList.map(( r ) =>
        {
            let buf: Buffer;
            if( Array.isArray( r.payload ))
            {
                buf = Buffer.from( r.payload );
            }
            else
            {
                buf = Buffer.from( r.payload, 'utf8' );
            }

            return {
                offset   : r.offset,
                payload  : buf,
                text     : () => buf.toString( 'utf8' ),
                json     : <T>() => JSON.parse( buf.toString( 'utf8' ))
            };
        });
    }

    async commitOffset( queue: string, groupId: string, offset: number ): Promise<void>
    {
        const payloadJson = Buffer.from( JSON.stringify({
            queue,
            group_id : groupId,
            offset
        }));

        const resp = await this.#connection.request( StandardOpcode.CommitOffset, payloadJson );
        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `CommitOffset error: ${ resp.payload.toString( 'utf8' ) }` );
        }
    }
}

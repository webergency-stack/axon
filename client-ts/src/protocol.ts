// IEEE 802.3 CRC32 Lookup Table
const CRC_TABLE = new Uint32Array( 256 );
const EMPTY_BUFFER = Buffer.alloc( 0 );

for( let i = 0; i < 256; i++ )
{
    let c = i;

    for( let k = 0; k < 8; k++ )
    {
        c = ( c & 1 ) ? ( 0xEDB88320 ^ ( c >>> 1 )) : ( c >>> 1 );
    }

    CRC_TABLE[ i ] = c >>> 0;
}

export function crc32( buf: Buffer ): number
{
    let crc = 0xFFFFFFFF;

    for( let i = 0; i < buf.length; i++ )
    {
        const byte = buf[ i ];

        if( byte === undefined ){ continue }

        crc = ( crc >>> 8 ) ^ CRC_TABLE[ ( crc ^ byte ) & 0xFF ]!;
    }

    return ( crc ^ 0xFFFFFFFF ) >>> 0;
}

export function toBuffer( payload: Buffer | string | Record<string, any> ): Buffer
{
    if( Buffer.isBuffer( payload )){ return payload }

    if( typeof payload === 'string' ){ return Buffer.from( payload, 'utf8' ) }

    return Buffer.from( JSON.stringify( payload ));
}

export const MAGIC = 0xA801;
export const PROTOCOL_VERSION = 0x01;
export const STANDARD_HEADER_LEN = 16;
export const COMPACT_FRAME_LEN = 2;

export enum CompactOpcode
{
    Ping = 0x01,
    Pong = 0x02
}

export enum StandardOpcode
{
    Handshake   = 0x08,
    HandshakeOk = 0x09,
    Auth        = 0x10,
    AuthOk      = 0x11,
    Disconnect  = 0x12,
    Publish     = 0x20,
    PubAck      = 0x21,
    Subscribe   = 0x30,
    Deliver     = 0x31,
    SubAck      = 0x32,
    Ack         = 0x40,
    Nack        = 0x41,
    CmdAck      = 0x42,
    JobProgress = 0x43,
    FetchOffset = 0x50,
    CommitOffset = 0x51,
    FetchResp   = 0x52,
    Admin       = 0x60,
    AdminOk     = 0x61,
    Error       = 0x7F
}

export const FrameFlags =
{
    BATCH               : 0x0001,
    ACK_QUORUM          : 0x0002,
    ACK_LOCAL           : 0x0004,
    RETAIN              : 0x0008,
    MISSED_OVERFLOW     : 0x0010,
    INTEGRITY_CRC32     : 0x0020,
    DELAYED             : 0x0040,
    DEPRECATION_WARNING : 0x0080,
    DRAINING            : 0x0100
} as const;

export const Capabilities =
{
    MICRO_BATCH   : 1 << 0,
    BINARY_STREAM : 1 << 1,
    COMPACT_PING  : 1 << 2,
    WEBSOCKET     : 1 << 3,
    JOB_PROGRESS  : 1 << 4,
    DRAIN_AWARE   : 1 << 5
} as const;

export type HandshakeRequest =
{
    client_name          : string
    client_version       : string
    min_protocol_version : number
    max_protocol_version : number
    capabilities         : number
}

export type HandshakeResponse =
{
    server_name           : string
    server_version        : string
    selected_version      : number
    capabilities          : number
    deprecation_warnings ?: string[]
}

export type StandardFrame =
{
    opcode        : StandardOpcode
    flags         : number
    correlationId : number
    payload       : Buffer
}

export type CompactFrame =
{
    opcode      : CompactOpcode
    urgentFlush : boolean
}

export type AxonFrame =
    | { type: 'compact', frame: CompactFrame }
    | { type: 'standard', frame: StandardFrame }

export function encodeCompactFrame( opcode: CompactOpcode, urgentFlush = false ): Buffer
{
    const buf = Buffer.allocUnsafe( COMPACT_FRAME_LEN );
    buf.writeUInt8( opcode, 0 );
    buf.writeUInt8( urgentFlush ? 0x01 : 0x00, 1 );

    return buf;
}

export function encodeStandardFrame
(
    opcode        : StandardOpcode,
    correlationId : number,
    payload       : Buffer,
    flags         = 0
): Buffer
{
    const header = Buffer.allocUnsafe( STANDARD_HEADER_LEN );
    header.writeUInt16BE( MAGIC, 0 );
    header.writeUInt8( PROTOCOL_VERSION, 2 );
    header.writeUInt8( opcode, 3 );
    header.writeUInt16BE( flags, 4 );
    header.writeUInt32BE( correlationId, 6 );
    header.writeUInt32BE( payload.length, 10 );

    const headerCrc = crc32( header.subarray( 0, 14 )) & 0xFFFF;
    header.writeUInt16BE( headerCrc, 14 );

    return payload.length === 0 ? header : Buffer.concat([ header, payload ]);
}

export class FrameDecoder
{
    #buffer: Buffer = EMPTY_BUFFER;

    push( chunk: Buffer ): void
    {
        if( chunk.length === 0 ){ return }

        this.#buffer = this.#buffer.length === 0
            ? chunk
            : Buffer.concat([ this.#buffer, chunk ]);
    }

    decode(): AxonFrame | null
    {
        if( this.#buffer.length === 0 ){ return null }

        const firstByte = this.#buffer[ 0 ];

        if( firstByte === undefined ){ return null }

        // Compact 2-byte frame: high bit is 0
        if( ( firstByte & 0x80 ) === 0 )
        {
            if( this.#buffer.length < COMPACT_FRAME_LEN ){ return null }

            const opcodeByte = this.#buffer.readUInt8( 0 );
            const flagsByte = this.#buffer.readUInt8( 1 );
            this.#buffer = this.#buffer.length === COMPACT_FRAME_LEN
                ? EMPTY_BUFFER
                : this.#buffer.subarray( COMPACT_FRAME_LEN );

            return {
                type  : 'compact',
                frame :
                {
                    opcode      : opcodeByte as CompactOpcode,
                    urgentFlush : ( flagsByte & 0x01 ) !== 0
                }
            };
        }

        // Standard frame: requires at least 16-byte header
        if( this.#buffer.length < STANDARD_HEADER_LEN ){ return null }

        const magic = this.#buffer.readUInt16BE( 0 );

        if( magic !== MAGIC )
        {
            throw new Error( `Invalid magic: 0x${ magic.toString(16) }` );
        }

        const opcode = this.#buffer.readUInt8( 3 ) as StandardOpcode;
        const flags = this.#buffer.readUInt16BE( 4 );
        const correlationId = this.#buffer.readUInt32BE( 6 );
        const payloadLen = this.#buffer.readUInt32BE( 10 );
        const expectedHeaderCrc = this.#buffer.readUInt16BE( 14 );

        const computedHeaderCrc = crc32( this.#buffer.subarray( 0, 14 )) & 0xFFFF;

        if( expectedHeaderCrc !== computedHeaderCrc )
        {
            throw new Error( `Header CRC mismatch: expected ${ expectedHeaderCrc }, got ${ computedHeaderCrc }` );
        }

        const totalLen = STANDARD_HEADER_LEN + payloadLen;

        if( this.#buffer.length < totalLen ){ return null }

        const payload = Buffer.from( this.#buffer.subarray( STANDARD_HEADER_LEN, totalLen ));
        this.#buffer = this.#buffer.length === totalLen
            ? EMPTY_BUFFER
            : this.#buffer.subarray( totalLen );

        return {
            type  : 'standard',
            frame :
            {
                opcode,
                flags,
                correlationId,
                payload
            }
        };
    }
}

export const DEFAULT_CLUSTER_SHARDS = 360;
export const DEFAULT_STREAM_PARTITIONS = 12;

export function shardIdForKey( key: string, shardCount = DEFAULT_CLUSTER_SHARDS ): number
{
    if( shardCount === 0 ){ return 0 }

    const buf = Buffer.from( key, 'utf8' );
    const hash = crc32( buf );

    return hash % shardCount;
}

export function shardIdForPartition( stream: string, partition: number, shardCount = DEFAULT_CLUSTER_SHARDS ): number
{
    return shardIdForKey( `${ stream }:p${ partition }`, shardCount );
}

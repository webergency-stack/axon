import crypto from 'node:crypto';

export type AegisEnvironment = 'live' | 'sandbox' | 'test';
export type AegisEffect = 'allow' | 'deny';

export type AegisRuleInput =
{
    effect  ?: AegisEffect
    service ?: string
    resource : string
    actions  : string[] | '*'
}

export type AegisRule =
{
    effect   : AegisEffect
    service  : string
    resource : string
    actions  : string[]
}

export type AegisBlockInput =
{
    id               ?: string
    issuer           ?: string
    subject          ?: string
    audience         ?: string
    tenantId         ?: string
    issuedAtMs       ?: number
    expiresAtMs      ?: number
    notBeforeMs      ?: number
    roles            ?: string[]
    claims           ?: Record<string, string>
    rules            ?: AegisRuleInput[]
    nextPublicKeyHex ?: string
}

export type MintRootAegisOptions =
{
    environment       ?: AegisEnvironment
    keyId             ?: string
    rootPrivateSeedHex : string
    block              : AegisBlockInput
    bearerAttenuable  ?: boolean
}

export type InspectedAegisBlock =
{
    id               ?: string
    issuer           ?: string
    subject          ?: string
    audience         ?: string
    tenantId         ?: string
    issuedAtMs       ?: number
    expiresAtMs      ?: number
    notBeforeMs      ?: number
    roles             : string[]
    claims            : Record<string, string>
    rules             : AegisRule[]
    nextPublicKeyHex ?: string
}

export type InspectedAegisToken =
{
    environment        : AegisEnvironment
    keyId              : string
    sealed             : boolean
    hasEphemeralSecret : boolean
    subject           ?: string
    audience          ?: string
    tenantId          ?: string
    expiresAtMs       ?: number
    notBeforeMs       ?: number
    roles              : string[]
    claims             : Record<string, string>
    blocks             : InspectedAegisBlock[]
}

export type VerifyAegisOptions =
{
    expectedEnvironment ?: AegisEnvironment
    expectedService     ?: string
    revokedIds          ?: Set<string> | string[]
    nowMs               ?: number
    clockSkewMs         ?: number
}

const AEGIS_WIRE_VERSION = 0x01;
const AEGIS_MAX_BLOCKS = 16;
const AEGIS_MAX_STRING_LEN = 65536;
const AEGIS_SIGN_DOMAIN = Buffer.from( 'WEBERGENCY-AEGIS-V1\0', 'utf8' );
const ED25519_PKCS8_PREFIX = Buffer.from( '302e020100300506032b657004220420', 'hex' );
const ED25519_SPKI_PREFIX = Buffer.from( '302a300506032b6570032100', 'hex' );

const ENV_FLAG_HAS_EPHEMERAL_SECRET = 0x01;

const BLOCK_FLAG_HAS_ID = 0x01;
const BLOCK_FLAG_HAS_ISS = 0x02;
const BLOCK_FLAG_HAS_SUB = 0x04;
const BLOCK_FLAG_HAS_AUD = 0x08;
const BLOCK_FLAG_HAS_TENANT = 0x10;
const BLOCK_FLAG_HAS_IAT_MS = 0x20;
const BLOCK_FLAG_HAS_EXP_MS = 0x40;
const BLOCK_FLAG_HAS_NBF_MS = 0x80;

const CHAIN_FLAG_HAS_NEXT_PK = 0x01;
const CHAIN_FLAG_HAS_ROLES = 0x02;
const CHAIN_FLAG_HAS_CLAIMS = 0x04;
const CHAIN_FLAG_HAS_RULES = 0x08;

const RULE_FLAG_DENY = 0x01;
const RULE_FLAG_HAS_CUSTOM_ACTIONS = 0x02;

const ACTION_READ = 1 << 0;
const ACTION_WRITE = 1 << 1;
const ACTION_PUBLISH = 1 << 2;
const ACTION_SUBSCRIBE = 1 << 3;
const ACTION_CREATE = 1 << 4;
const ACTION_DELETE = 1 << 5;
const ACTION_ACK = 1 << 6;
const ACTION_ALL = 1 << 7;

type InternalBlock =
{
    block    : InspectedAegisBlock
    rawBody  : Buffer
    signature : Buffer
}

type InternalToken =
{
    environment   : AegisEnvironment
    keyId         : string
    blocks        : InternalBlock[]
    ephemeralSeed : Buffer | null
}

function envToCode( env: AegisEnvironment ): number
{
    if( env === 'live' ){ return 0x01 }
    if( env === 'sandbox' ){ return 0x02 }
    if( env === 'test' ){ return 0x03 }

    throw new Error( `Unsupported Aegis environment '${ env }'` );
}

function codeToEnv( code: number ): AegisEnvironment
{
    if( code === 0x01 ){ return 'live' }
    if( code === 0x02 ){ return 'sandbox' }
    if( code === 0x03 ){ return 'test' }

    throw new Error( `Unsupported Aegis env code 0x${ code.toString( 16 ) }` );
}

function parseEnvPrefix( seg: string ): AegisEnvironment
{
    if( seg === 'live' ){ return 'live' }
    if( seg === 'sandbox' || seg === 'sbx' ){ return 'sandbox' }
    if( seg === 'test' ){ return 'test' }

    throw new Error( `Unsupported Aegis environment prefix '${ seg }'` );
}

function encodeVarint( n: number | bigint ): Buffer
{
    let val = typeof n === 'bigint' ? n : BigInt( n );

    if( val < 0n )
    {
        throw new Error( 'Aegis varint value cannot be negative' );
    }

    const bytes: number[] = [];

    while( true )
    {
        const b = Number( val & 0x7fn );
        val >>= 7n;

        if( val === 0n )
        {
            bytes.push( b );

            return Buffer.from( bytes );
        }
        else
        {
            bytes.push( b | 0x80 );
        }
    }
}

function readVarint( buf: Buffer, state: { pos: number } ): bigint
{
    let out = 0n;
    let shift = 0n;

    for( let i = 0; i < 10; i++ )
    {
        if( state.pos >= buf.length )
        {
            throw new Error( 'Truncated varint in Aegis token' );
        }

        const b = buf[ state.pos++ ];

        if( i === 9 && b > 0x01 )
        {
            throw new Error( 'Varint overflow in Aegis token' );
        }

        out |= BigInt( b & 0x7f ) << shift;

        if(( b & 0x80 ) === 0 )
        {
            return out;
        }

        shift += 7n;
    }

    throw new Error( 'Overlong varint in Aegis token' );
}

function encodeStr( s: string ): Buffer
{
    const utf8 = Buffer.from( s, 'utf8' );

    if( utf8.length > AEGIS_MAX_STRING_LEN )
    {
        throw new Error( 'String field exceeds Aegis limit' );
    }

    return Buffer.concat([ encodeVarint( utf8.length ), utf8 ]);
}

function readStr( buf: Buffer, state: { pos: number } ): string
{
    const lenBig = readVarint( buf, state );
    const len = Number( lenBig );

    if( len > AEGIS_MAX_STRING_LEN || state.pos + len > buf.length )
    {
        throw new Error( 'Truncated string field in Aegis token' );
    }

    const s = buf.subarray( state.pos, state.pos + len ).toString( 'utf8' );
    state.pos += len;

    return s;
}

function readU8( buf: Buffer, state: { pos: number } ): number
{
    if( state.pos >= buf.length )
    {
        throw new Error( 'Unexpected EOF in Aegis token' );
    }

    return buf[ state.pos++ ];
}

function readExact( buf: Buffer, state: { pos: number }, len: number ): Buffer
{
    if( state.pos + len > buf.length )
    {
        throw new Error( 'Unexpected EOF reading fixed bytes in Aegis token' );
    }

    const slice = Buffer.from( buf.subarray( state.pos, state.pos + len ) );
    state.pos += len;

    return slice;
}

function mapActionBit( norm: string ): number | null
{
    switch( norm )
    {
        case 'read':
        case 'get':
        case 'inspect':
        case 'fetch':
        case 'state:read':
        case 'metrics:read':
        case 'dlq:inspect':
        case 'super:read':
            return ACTION_READ;
        case 'write':
        case 'put':
        case 'update':
        case 'user:manage':
        case 'tenant:admin':
        case 'dlq:replay':
            return ACTION_WRITE;
        case 'publish':
        case 'pub':
        case 'produce':
            return ACTION_PUBLISH;
        case 'subscribe':
        case 'sub':
        case 'consume':
            return ACTION_SUBSCRIBE;
        case 'create':
        case 'topic:create':
        case 'queue:create':
            return ACTION_CREATE;
        case 'delete':
        case 'purge':
        case 'remove':
        case 'topic:delete':
        case 'queue:delete':
        case 'queue:purge':
            return ACTION_DELETE;
        case 'ack':
        case 'acknowledge':
        case 'nack':
        case 'progress':
        case 'commit_offset':
            return ACTION_ACK;
        case '*':
        case 'all':
        case 'admin':
        case 'super:admin':
            return ACTION_ALL;
        default:
            return null;
    }
}

function encodeActionSet( actions: string[] | '*' ): { bits: number; custom: string[] }
{
    const list = actions === '*' ? [ '*' ] : actions;
    let bits = 0;
    const customSet = new Set<string>();

    for( const raw of list )
    {
        const norm = raw.trim().toLowerCase();

        if( !norm ){ continue }

        const bit = mapActionBit( norm );

        if( bit !== null )
        {
            bits |= bit;
        }
        else
        {
            customSet.add( norm );
        }
    }

    const custom = Array.from( customSet ).sort();

    return { bits, custom };
}

function decodeActionSet( bits: number, custom: string[] ): string[]
{
    const out: string[] = [];
    const pairs: Array<[ number, string ]> = [
        [ ACTION_READ, 'read' ],
        [ ACTION_WRITE, 'write' ],
        [ ACTION_PUBLISH, 'publish' ],
        [ ACTION_SUBSCRIBE, 'subscribe' ],
        [ ACTION_CREATE, 'create' ],
        [ ACTION_DELETE, 'delete' ],
        [ ACTION_ACK, 'ack' ],
        [ ACTION_ALL, '*' ]
    ];

    for( const [ bit, label ] of pairs )
    {
        if(( bits & bit ) !== 0 )
        {
            out.push( label );
        }
    }

    for( const c of custom )
    {
        out.push( c );
    }

    return out;
}

function actionSetAllows( bits: number, custom: string[], action: string ): boolean
{
    const norm = action.trim().toLowerCase();

    if( !norm ){ return false }

    if(( bits & ACTION_ALL ) !== 0 ){ return true }

    const mapped = mapActionBit( norm );

    if( mapped !== null )
    {
        return ( bits & mapped ) !== 0;
    }

    return custom.includes( norm );
}

function parseHexSeedToPrivateKey( seedHex: string ): crypto.KeyObject
{
    const trimmed = seedHex.trim();

    if( trimmed.startsWith( 'sk_' ) )
    {
        const parts = trimmed.split( '_' );

        if( parts.length !== 5 )
        {
            throw new Error( 'API key format must be sk_<env>_<svc>_<id>_<secret>' );
        }

        const secret = parts[ 4 ];
        let val = 0n;

        for( let i = 0; i < secret.length; i++ )
        {
            const code = secret.charCodeAt( i );
            const d = code <= 57 ? BigInt( code - 48 ) : BigInt( code - 87 );
            val = val * 36n + d;
        }

        const seedBuf = Buffer.from( val.toString( 16 ).padStart( 64, '0' ), 'hex' );
        const pkcs8 = Buffer.concat([ ED25519_PKCS8_PREFIX, seedBuf ]);

        return crypto.createPrivateKey({ key: pkcs8, format: 'der', type: 'pkcs8' });
    }

    if( !/^[0-9a-fA-F]{64}$/.test( trimmed ) )
    {
        throw new Error( 'Ed25519 private seed must be 64 hex characters' );
    }

    const seed = Buffer.from( trimmed, 'hex' );
    const pkcs8 = Buffer.concat([ ED25519_PKCS8_PREFIX, seed ]);

    return crypto.createPrivateKey({ key: pkcs8, format: 'der', type: 'pkcs8' });
}

function rawPublicKeyFromHex( hexPk: string ): Buffer
{
    const trimmed = hexPk.trim();

    if( !/^[0-9a-fA-F]{64}$/.test( trimmed ) )
    {
        throw new Error( 'Ed25519 public key must be 64 hex characters' );
    }

    return Buffer.from( trimmed, 'hex' );
}

function publicKeyObjectFromRaw( rawPk: Buffer ): crypto.KeyObject
{
    const spki = Buffer.concat([ ED25519_SPKI_PREFIX, rawPk ]);

    return crypto.createPublicKey({ key: spki, format: 'der', type: 'spki' });
}

function encodeBlockBody( blk: AegisBlockInput ): { body: Buffer; inspected: InspectedAegisBlock }
{
    const parts: Buffer[] = [];
    let blockFlags = 0;

    if( blk.id !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_ID }
    if( blk.issuer !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_ISS }
    if( blk.subject !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_SUB }
    if( blk.audience !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_AUD }
    if( blk.tenantId !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_TENANT }
    if( blk.issuedAtMs !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_IAT_MS }
    if( blk.expiresAtMs !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_EXP_MS }
    if( blk.notBeforeMs !== undefined ){ blockFlags |= BLOCK_FLAG_HAS_NBF_MS }

    const roles = blk.roles ? [ ...blk.roles ] : [];
    const claimsEntries = blk.claims
        ? Object.entries( blk.claims ).sort(( a, b ) => ( a[ 0 ] < b[ 0 ] ? -1 : a[ 0 ] > b[ 0 ] ? 1 : 0 ))
        : [];
    const rulesInput = blk.rules ?? [];

    let chainFlags = 0;

    if( blk.nextPublicKeyHex !== undefined ){ chainFlags |= CHAIN_FLAG_HAS_NEXT_PK }
    if( roles.length > 0 ){ chainFlags |= CHAIN_FLAG_HAS_ROLES }
    if( claimsEntries.length > 0 ){ chainFlags |= CHAIN_FLAG_HAS_CLAIMS }
    if( rulesInput.length > 0 ){ chainFlags |= CHAIN_FLAG_HAS_RULES }

    parts.push( Buffer.from([ blockFlags, chainFlags ]) );

    if( blk.id !== undefined ){ parts.push( encodeStr( blk.id ) ) }
    if( blk.issuer !== undefined ){ parts.push( encodeStr( blk.issuer ) ) }
    if( blk.subject !== undefined ){ parts.push( encodeStr( blk.subject ) ) }
    if( blk.audience !== undefined ){ parts.push( encodeStr( blk.audience ) ) }
    if( blk.tenantId !== undefined ){ parts.push( encodeStr( blk.tenantId ) ) }
    if( blk.issuedAtMs !== undefined ){ parts.push( encodeVarint( blk.issuedAtMs ) ) }
    if( blk.expiresAtMs !== undefined ){ parts.push( encodeVarint( blk.expiresAtMs ) ) }
    if( blk.notBeforeMs !== undefined ){ parts.push( encodeVarint( blk.notBeforeMs ) ) }

    if( roles.length > 0 )
    {
        parts.push( encodeVarint( roles.length ) );

        for( const r of roles )
        {
            parts.push( encodeStr( r ) );
        }
    }

    if( claimsEntries.length > 0 )
    {
        parts.push( encodeVarint( claimsEntries.length ) );

        for( const [ k, v ] of claimsEntries )
        {
            parts.push( encodeStr( k ) );
            parts.push( encodeStr( v ) );
        }
    }

    const normalizedRules: AegisRule[] = [];

    if( rulesInput.length > 0 )
    {
        parts.push( encodeVarint( rulesInput.length ) );

        for( const r of rulesInput )
        {
            const effect: AegisEffect = r.effect ?? 'allow';
            const service = r.service ?? '*';
            const { bits, custom } = encodeActionSet( r.actions );
            let ruleFlags = 0;

            if( effect === 'deny' ){ ruleFlags |= RULE_FLAG_DENY }
            if( custom.length > 0 ){ ruleFlags |= RULE_FLAG_HAS_CUSTOM_ACTIONS }

            parts.push( Buffer.from([ ruleFlags ]) );
            parts.push( encodeStr( service ) );
            parts.push( encodeStr( r.resource ) );
            parts.push( Buffer.from([ bits ]) );

            if( custom.length > 0 )
            {
                parts.push( encodeVarint( custom.length ) );

                for( const c of custom )
                {
                    parts.push( encodeStr( c ) );
                }
            }

            normalizedRules.push(
            {
                effect,
                service,
                resource : r.resource,
                actions  : decodeActionSet( bits, custom )
            });
        }
    }

    if( blk.nextPublicKeyHex !== undefined )
    {
        parts.push( rawPublicKeyFromHex( blk.nextPublicKeyHex ) );
    }

    const claimsObj: Record<string, string> = {};

    for( const [ k, v ] of claimsEntries )
    {
        claimsObj[ k ] = v;
    }

    return {
        body      : Buffer.concat( parts ),
        inspected :
        {
            id               : blk.id,
            issuer           : blk.issuer,
            subject          : blk.subject,
            audience         : blk.audience,
            tenantId         : blk.tenantId,
            issuedAtMs       : blk.issuedAtMs,
            expiresAtMs      : blk.expiresAtMs,
            notBeforeMs      : blk.notBeforeMs,
            roles,
            claims           : claimsObj,
            rules            : normalizedRules,
            nextPublicKeyHex : blk.nextPublicKeyHex?.trim().toLowerCase()
        }
    };
}

function decodeBlockBody( body: Buffer ): InspectedAegisBlock
{
    const state = { pos: 0 };
    const blockFlags = readU8( body, state );
    const chainFlags = readU8( body, state );

    if(( chainFlags & 0xf0 ) !== 0 )
    {
        throw new Error( 'Unsupported chain flags in Aegis block' );
    }

    const block: InspectedAegisBlock =
    {
        roles  : [],
        claims : {},
        rules  : []
    };

    if(( blockFlags & BLOCK_FLAG_HAS_ID ) !== 0 ){ block.id = readStr( body, state ) }
    if(( blockFlags & BLOCK_FLAG_HAS_ISS ) !== 0 ){ block.issuer = readStr( body, state ) }
    if(( blockFlags & BLOCK_FLAG_HAS_SUB ) !== 0 ){ block.subject = readStr( body, state ) }
    if(( blockFlags & BLOCK_FLAG_HAS_AUD ) !== 0 ){ block.audience = readStr( body, state ) }
    if(( blockFlags & BLOCK_FLAG_HAS_TENANT ) !== 0 ){ block.tenantId = readStr( body, state ) }
    if(( blockFlags & BLOCK_FLAG_HAS_IAT_MS ) !== 0 ){ block.issuedAtMs = Number( readVarint( body, state ) ) }
    if(( blockFlags & BLOCK_FLAG_HAS_EXP_MS ) !== 0 ){ block.expiresAtMs = Number( readVarint( body, state ) ) }
    if(( blockFlags & BLOCK_FLAG_HAS_NBF_MS ) !== 0 ){ block.notBeforeMs = Number( readVarint( body, state ) ) }

    if(( chainFlags & CHAIN_FLAG_HAS_ROLES ) !== 0 )
    {
        const count = Number( readVarint( body, state ) );

        for( let i = 0; i < count; i++ )
        {
            block.roles.push( readStr( body, state ) );
        }
    }

    if(( chainFlags & CHAIN_FLAG_HAS_CLAIMS ) !== 0 )
    {
        const count = Number( readVarint( body, state ) );

        for( let i = 0; i < count; i++ )
        {
            const k = readStr( body, state );
            const v = readStr( body, state );
            block.claims[ k ] = v;
        }
    }

    if(( chainFlags & CHAIN_FLAG_HAS_RULES ) !== 0 )
    {
        const count = Number( readVarint( body, state ) );

        for( let i = 0; i < count; i++ )
        {
            const ruleFlags = readU8( body, state );

            if(( ruleFlags & 0xfc ) !== 0 )
            {
                throw new Error( 'Unsupported rule flags in Aegis block' );
            }

            const effect: AegisEffect = ( ruleFlags & RULE_FLAG_DENY ) !== 0 ? 'deny' : 'allow';
            const service = readStr( body, state );
            const resource = readStr( body, state );
            const bits = readU8( body, state );
            const custom: string[] = [];

            if(( ruleFlags & RULE_FLAG_HAS_CUSTOM_ACTIONS ) !== 0 )
            {
                const cCount = Number( readVarint( body, state ) );

                for( let j = 0; j < cCount; j++ )
                {
                    custom.push( readStr( body, state ) );
                }
            }

            block.rules.push(
            {
                effect,
                service,
                resource,
                actions : decodeActionSet( bits, custom )
            });
        }
    }

    if(( chainFlags & CHAIN_FLAG_HAS_NEXT_PK ) !== 0 )
    {
        block.nextPublicKeyHex = readExact( body, state, 32 ).toString( 'hex' );
    }

    if( state.pos !== body.length )
    {
        throw new Error( 'Trailing bytes in Aegis block body' );
    }

    return block;
}

function buildBlock0Transcript( env: AegisEnvironment, keyId: string, rawBody: Buffer ): Buffer
{
    return Buffer.concat(
    [
        AEGIS_SIGN_DOMAIN,
        Buffer.from([ 0x00, envToCode( env ) ]),
        encodeStr( keyId ),
        rawBody
    ]);
}

function buildChainedTranscript( blockIdx: number, prevSig: Buffer, rawBody: Buffer ): Buffer
{
    return Buffer.concat(
    [
        AEGIS_SIGN_DOMAIN,
        Buffer.from([ blockIdx & 0xff ]),
        prevSig,
        rawBody
    ]);
}

function parseInternalToken( rawToken: string ): InternalToken
{
    const trimmed = rawToken.trim();

    if( !trimmed.startsWith( 'aegis_' ) )
    {
        throw new Error( 'Aegis token must start with aegis_' );
    }

    const rest = trimmed.slice( 'aegis_'.length );
    const delimIdx = rest.indexOf( '_' );

    if( delimIdx <= 0 )
    {
        throw new Error( 'Aegis token missing <env>_ delimiter' );
    }

    const envStr = rest.slice( 0, delimIdx );
    const b64 = rest.slice( delimIdx + 1 );
    const strEnv = parseEnvPrefix( envStr );

    if( !b64 || !/^[A-Za-z0-9_-]+$/.test( b64 ) )
    {
        throw new Error( 'Aegis token payload must be unpadded base64url' );
    }

    const wire = Buffer.from( b64, 'base64url' );
    const state = { pos: 0 };
    const version = readU8( wire, state );

    if( version !== AEGIS_WIRE_VERSION )
    {
        throw new Error( `Unsupported Aegis wire version: ${ version }` );
    }

    const envFlags = readU8( wire, state );

    if(( envFlags & ~ENV_FLAG_HAS_EPHEMERAL_SECRET ) !== 0 )
    {
        throw new Error( 'Unsupported Aegis envelope flags' );
    }

    const wireEnv = codeToEnv( readU8( wire, state ) );

    if( wireEnv !== strEnv )
    {
        throw new Error( 'Aegis environment mismatch between prefix and wire header' );
    }

    const keyId = readStr( wire, state );

    if( !keyId )
    {
        throw new Error( 'Aegis keyId cannot be empty' );
    }

    const blockCount = Number( readVarint( wire, state ) );

    if( blockCount <= 0 || blockCount > AEGIS_MAX_BLOCKS )
    {
        throw new Error( 'Invalid Aegis block count' );
    }

    const blocks: InternalBlock[] = [];

    for( let i = 0; i < blockCount; i++ )
    {
        const bodyLen = Number( readVarint( wire, state ) );

        if( bodyLen <= 0 || state.pos + bodyLen + 64 > wire.length )
        {
            throw new Error( 'Truncated Aegis block' );
        }

        const rawBody = Buffer.from( wire.subarray( state.pos, state.pos + bodyLen ) );
        state.pos += bodyLen;
        const signature = readExact( wire, state, 64 );
        const block = decodeBlockBody( rawBody );
        blocks.push({ block, rawBody, signature });
    }

    const ephemeralSeed = ( envFlags & ENV_FLAG_HAS_EPHEMERAL_SECRET ) !== 0
        ? readExact( wire, state, 32 )
        : null;

    if( state.pos !== wire.length )
    {
        throw new Error( 'Trailing bytes in Aegis envelope' );
    }

    return {
        environment : wireEnv,
        keyId,
        blocks,
        ephemeralSeed
    };
}

function encodeInternalToken( tok: InternalToken ): string
{
    const parts: Buffer[] =
    [
        Buffer.from([
            AEGIS_WIRE_VERSION,
            tok.ephemeralSeed ? ENV_FLAG_HAS_EPHEMERAL_SECRET : 0,
            envToCode( tok.environment )
        ]),
        encodeStr( tok.keyId ),
        encodeVarint( tok.blocks.length )
    ];

    for( const b of tok.blocks )
    {
        parts.push( encodeVarint( b.rawBody.length ) );
        parts.push( b.rawBody );
        parts.push( b.signature );
    }

    if( tok.ephemeralSeed )
    {
        parts.push( tok.ephemeralSeed );
    }

    const wire = Buffer.concat( parts );

    return `aegis_${ tok.environment }_${ wire.toString( 'base64url' ) }`;
}

function foldInspectedToken( tok: InternalToken ): InspectedAegisToken
{
    let subject: string | undefined;
    let audience: string | undefined;
    let tenantId: string | undefined;
    let expiresAtMs: number | undefined;
    let notBeforeMs: number | undefined;
    let roles: string[] = tok.blocks[ 0 ] ? [ ...tok.blocks[ 0 ].block.roles ] : [];
    const claims: Record<string, string> = {};

    for( let idx = 0; idx < tok.blocks.length; idx++ )
    {
        const b = tok.blocks[ idx ].block;

        if( b.subject !== undefined )
        {
            if( subject !== undefined && subject !== b.subject )
            {
                throw new Error( 'Aegis chain cannot reassign bound subject' );
            }

            subject = b.subject;
        }

        if( b.tenantId !== undefined )
        {
            if( tenantId !== undefined && tenantId !== '*' && tenantId !== b.tenantId )
            {
                throw new Error( 'Aegis chain cannot reassign bound tenant' );
            }

            tenantId = b.tenantId;
        }

        if( b.audience !== undefined )
        {
            if( audience !== undefined && audience !== '*' && audience !== b.audience )
            {
                throw new Error( 'Aegis chain cannot widen bound audience' );
            }

            audience = b.audience;
        }

        if( idx > 0 && b.roles.length > 0 && roles.length > 0 )
        {
            roles = roles.filter(( r ) => b.roles.includes( r ) );
        }

        for( const [ k, v ] of Object.entries( b.claims ) )
        {
            if( claims[ k ] !== undefined && claims[ k ] !== v )
            {
                throw new Error( `Aegis chain cannot overwrite claim '${ k }'` );
            }

            claims[ k ] = v;
        }

        if( b.expiresAtMs !== undefined )
        {
            expiresAtMs = expiresAtMs === undefined ? b.expiresAtMs : Math.min( expiresAtMs, b.expiresAtMs );
        }

        if( b.notBeforeMs !== undefined )
        {
            notBeforeMs = notBeforeMs === undefined ? b.notBeforeMs : Math.max( notBeforeMs, b.notBeforeMs );
        }
    }

    const last = tok.blocks[ tok.blocks.length - 1 ];

    return {
        environment        : tok.environment,
        keyId              : tok.keyId,
        sealed             : tok.ephemeralSeed === null && last?.block.nextPublicKeyHex === undefined,
        hasEphemeralSecret : tok.ephemeralSeed !== null,
        subject,
        audience,
        tenantId,
        expiresAtMs,
        notBeforeMs,
        roles,
        claims,
        blocks             : tok.blocks.map(( b ) => b.block )
    };
}

export function generateEd25519Seed(): { seedHex: string; publicKeyHex: string }
{
    const seed = crypto.randomBytes( 32 );
    const pkcs8 = Buffer.concat([ ED25519_PKCS8_PREFIX, seed ]);
    const privKey = crypto.createPrivateKey({ key: pkcs8, format: 'der', type: 'pkcs8' });
    const spki = Buffer.from( crypto.createPublicKey( privKey ).export({ format: 'der', type: 'spki' }) );

    return {
        seedHex      : seed.toString( 'hex' ),
        publicKeyHex : spki.subarray( -32 ).toString( 'hex' )
    };
}

export function mintRootAegisToken( options: MintRootAegisOptions ): string
{
    const environment: AegisEnvironment = options.environment ?? 'live';
    const keyId = options.keyId ?? 'root';
    const privKey = parseHexSeedToPrivateKey( options.rootPrivateSeedHex );
    const blockInput: AegisBlockInput = { ...options.block };
    let ephemeralSeed: Buffer | null = null;

    if( options.bearerAttenuable )
    {
        const eph = generateEd25519Seed();
        ephemeralSeed = Buffer.from( eph.seedHex, 'hex' );
        blockInput.nextPublicKeyHex = eph.publicKeyHex;
    }

    const { body, inspected } = encodeBlockBody( blockInput );
    const transcript = buildBlock0Transcript( environment, keyId, body );
    const signature = crypto.sign( null, transcript, privKey );

    return encodeInternalToken(
    {
        environment,
        keyId,
        blocks : [ { block: inspected, rawBody: body, signature } ],
        ephemeralSeed
    });
}

export function attenuateAegisToken
(
    rawToken             : string,
    attenuation          : AegisBlockInput,
    holderPrivateSeedHex?: string
): string
{
    const parsed = parseInternalToken( rawToken );

    if( parsed.blocks.length >= AEGIS_MAX_BLOCKS )
    {
        throw new Error( 'Aegis token chain exceeded maximum depth' );
    }

    const last = parsed.blocks[ parsed.blocks.length - 1 ];

    if( !last.block.nextPublicKeyHex )
    {
        throw new Error( 'Cannot attenuate sealed Aegis token' );
    }

    let privKey: crypto.KeyObject;
    const nextBlockInput: AegisBlockInput = { ...attenuation };

    if( holderPrivateSeedHex !== undefined )
    {
        privKey = parseHexSeedToPrivateKey( holderPrivateSeedHex );
    }
    else if( parsed.ephemeralSeed !== null )
    {
        privKey = parseHexSeedToPrivateKey( parsed.ephemeralSeed.toString( 'hex' ) );
        nextBlockInput.nextPublicKeyHex = undefined;
    }
    else
    {
        throw new Error( 'Aegis attenuation requires holderPrivateSeedHex or an ephemeral bearer seed' );
    }

    const holderSpki = Buffer.from( crypto.createPublicKey( privKey ).export({ format: 'der', type: 'spki' }) );
    const holderPubHex = holderSpki.subarray( -32 ).toString( 'hex' );

    if( holderPubHex !== last.block.nextPublicKeyHex )
    {
        throw new Error( 'Holder keypair does not match expected nextPublicKeyHex' );
    }

    const { body, inspected } = encodeBlockBody( nextBlockInput );
    const transcript = buildChainedTranscript( parsed.blocks.length, last.signature, body );
    const signature = crypto.sign( null, transcript, privKey );

    const updated: InternalToken =
    {
        environment   : parsed.environment,
        keyId         : parsed.keyId,
        blocks        : [ ...parsed.blocks, { block: inspected, rawBody: body, signature } ],
        ephemeralSeed : null
    };

    // Check monotonic invariants before returning.
    foldInspectedToken( updated );

    return encodeInternalToken( updated );
}

export function inspectAegisToken( rawToken: string ): InspectedAegisToken
{
    const parsed = parseInternalToken( rawToken );

    return foldInspectedToken( parsed );
}

export function verifyAegisTokenOffline
(
    rawToken       : string,
    rootPublicKeys : Record<string, string>,
    options        : VerifyAegisOptions = {}
): InspectedAegisToken
{
    const parsed = parseInternalToken( rawToken );

    if( options.expectedEnvironment && parsed.environment !== options.expectedEnvironment )
    {
        throw new Error( `Aegis environment '${ parsed.environment }' rejected` );
    }

    if( parsed.ephemeralSeed !== null )
    {
        throw new Error( 'Unsealed bearer-attenuable Aegis token must be attenuated and sealed first' );
    }

    const last = parsed.blocks[ parsed.blocks.length - 1 ];

    if( last.block.nextPublicKeyHex !== undefined )
    {
        throw new Error( 'Unsealed Aegis token: final block requires attenuation' );
    }

    const rootPkHex = rootPublicKeys[ parsed.keyId ];

    if( !rootPkHex )
    {
        throw new Error( `Unknown Aegis root keyId '${ parsed.keyId }'` );
    }

    const rootPub = publicKeyObjectFromRaw( rawPublicKeyFromHex( rootPkHex ) );
    const b0 = parsed.blocks[ 0 ];
    const b0Transcript = buildBlock0Transcript( parsed.environment, parsed.keyId, b0.rawBody );

    if( !crypto.verify( null, b0Transcript, rootPub, b0.signature ) )
    {
        throw new Error( 'Aegis root signature verification failed' );
    }

    for( let idx = 1; idx < parsed.blocks.length; idx++ )
    {
        const prev = parsed.blocks[ idx - 1 ];
        const curr = parsed.blocks[ idx ];

        if( !prev.block.nextPublicKeyHex )
        {
            throw new Error( 'Invalid Aegis chain: preceding block was already sealed' );
        }

        const signerPub = publicKeyObjectFromRaw( rawPublicKeyFromHex( prev.block.nextPublicKeyHex ) );
        const transcript = buildChainedTranscript( idx, prev.signature, curr.rawBody );

        if( !crypto.verify( null, transcript, signerPub, curr.signature ) )
        {
            throw new Error( `Aegis chained signature verification failed at block ${ idx }` );
        }
    }

    const folded = foldInspectedToken( parsed );
    const revokedSet = options.revokedIds
        ? ( options.revokedIds instanceof Set ? options.revokedIds : new Set( options.revokedIds ) )
        : null;

    if( revokedSet )
    {
        for( const b of parsed.blocks )
        {
            if( b.block.id && revokedSet.has( b.block.id ) )
            {
                throw new Error( `Aegis token '${ b.block.id }' has been revoked` );
            }
        }
    }

    if( options.expectedService && folded.audience && folded.audience !== '*' && folded.audience !== options.expectedService )
    {
        throw new Error( `Aegis audience '${ folded.audience }' does not match '${ options.expectedService }'` );
    }

    const nowMs = options.nowMs ?? Date.now();
    const skewMs = options.clockSkewMs ?? 5000;

    if( folded.expiresAtMs !== undefined && nowMs > folded.expiresAtMs + skewMs )
    {
        throw new Error( 'Aegis token expired' );
    }

    if( folded.notBeforeMs !== undefined && nowMs + skewMs < folded.notBeforeMs )
    {
        throw new Error( 'Aegis token is not valid yet' );
    }

    return folded;
}

export function aegisActionBitsDebug( actions: string[] | '*' ): number
{
    return encodeActionSet( actions ).bits;
}

export function aegisActionAllows( rule: AegisRule, action: string ): boolean
{
    const { bits, custom } = encodeActionSet( rule.actions );

    return actionSetAllows( bits, custom, action );
}

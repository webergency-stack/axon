import { AxonConnection } from './connection.js';
import { StandardFrame, StandardOpcode } from './protocol.js';

export type CreateQueueOptions =
{
    name            : string
    queueType       : 'pubsub' | 'single_consumer' | 'multi_consumer'
    maxMessages    ?: number
    maxBytes       ?: number
    overflowPolicy ?: 'reject-publish' | 'drop-oldest' | 'drop-newest'
    dlq            ?: string
    storageTier    ?: 'memory' | 'disk'
    partitions     ?: number
}

export type TenantQuotas =
{
    maxQueues                 ?: number
    maxStorageBytes           ?: number
    maxPublishRateBytesPerSec ?: number
    maxConnections            ?: number
    maxInflightLeases         ?: number
}

export type ShardPlacement =
{
    shard_id         : number
    leader_node_id   : number
    replica_node_ids : number[]
}

export type ClusterStatusResult =
{
    nodeId       : number
    leader      ?: number | null
    membership   : number[]
    totalShards ?: number
    shards      ?: ShardPlacement[]
}

export type CreateApiKeyOptions =
{
    name         : string
    environment ?: 'live' | 'sandbox' | 'test'
    tenantId    ?: string
    role        ?: string
    permissions ?: string[]
}

export type CreateApiKeyResult =
{
    apiKey : string
    keyId  : string
}

export class AxonAdmin
{
    #connection: AxonConnection;

    constructor( connection: AxonConnection )
    {
        this.#connection = connection;
    }

    async #sendAdmin( req: Record<string, any>, label: string ): Promise<StandardFrame>
    {
        const body = Buffer.from( JSON.stringify( req ));
        const resp = await this.#connection.request( StandardOpcode.Admin, body );

        if( resp.opcode === StandardOpcode.Error )
        {
            throw new Error( `${ label } error: ${ resp.payload.toString('utf8') }` );
        }

        return resp;
    }

    async createQueue( options: CreateQueueOptions ): Promise<void>
    {
        const req =
        {
            action          : 'create_queue',
            name            : options.name,
            queue_type      : options.queueType,
            max_messages    : options.maxMessages ?? 50000,
            max_bytes       : options.maxBytes ?? 67108864,
            overflow_policy : options.overflowPolicy ?? 'reject-publish',
            dlq             : options.dlq,
            storage_tier    : options.storageTier ?? 'memory',
            partitions      : options.partitions
        };

        await this.#sendAdmin( req, 'CreateQueue' );
    }

    async deleteQueue( name: string ): Promise<void>
    {
        const req =
        {
            action : 'delete_queue',
            name
        };

        await this.#sendAdmin( req, 'DeleteQueue' );
    }

    async setAcl( role: string, permissions: string[], pattern: string, tenantId = '*' ): Promise<void>
    {
        const req =
        {
            action    : 'set_acl',
            tenant_id : tenantId,
            role,
            permissions,
            pattern
        };

        await this.#sendAdmin( req, 'SetAcl' );
    }

    async deleteAcl( role: string ): Promise<void>
    {
        const req =
        {
            action : 'delete_acl',
            role
        };

        await this.#sendAdmin( req, 'DeleteAcl' );
    }

    async deleteTenantAcl( tenantId: string ): Promise<void>
    {
        const req =
        {
            action    : 'delete_tenant_acl',
            tenant_id : tenantId
        };

        await this.#sendAdmin( req, 'DeleteTenantAcl' );
    }

    async setTenantQuotas( tenantId: string, quotas: TenantQuotas ): Promise<void>
    {
        const req =
        {
            action    : 'set_tenant_quotas',
            tenant_id : tenantId,
            quotas    :
            {
                max_queues                     : quotas.maxQueues ?? 1000,
                max_storage_bytes              : quotas.maxStorageBytes ?? 1073741824,
                max_publish_rate_bytes_per_sec : quotas.maxPublishRateBytesPerSec ?? 10485760,
                max_connections                : quotas.maxConnections ?? 1000,
                max_inflight_leases            : quotas.maxInflightLeases ?? 500
            }
        };

        await this.#sendAdmin( req, 'SetTenantQuotas' );
    }

    async clusterStatus(): Promise<ClusterStatusResult>
    {
        const req =
        {
            action : 'cluster_status'
        };

        const resp = await this.#sendAdmin( req, 'ClusterStatus' );
        const json = JSON.parse( resp.payload.toString('utf8') );
        const info = json.cluster_info;

        return {
            nodeId      : info.node_id,
            leader      : info.leader,
            membership  : info.membership ?? [],
            totalShards : info.total_shards,
            shards      : info.shards
        };
    }

    async replayDlq( dlqName: string, targetQueue: string, limit?: number ): Promise<string>
    {
        const req =
        {
            action       : 'replay_dlq',
            dlq_name     : dlqName,
            target_queue : targetQueue,
            limit
        };

        const resp = await this.#sendAdmin( req, 'ReplayDlq' );
        const json = JSON.parse( resp.payload.toString( 'utf8' ) );
        return json.message ?? 'DLQ replayed successfully';
    }

    async purgeQueue( name: string ): Promise<string>
    {
        const req =
        {
            action : 'purge_queue',
            name
        };

        const resp = await this.#sendAdmin( req, 'PurgeQueue' );
        const json = JSON.parse( resp.payload.toString( 'utf8' ) );
        return json.message ?? 'Queue purged successfully';
    }

    async addNode( nodeId: number, addr: string ): Promise<ClusterStatusResult>
    {
        const req =
        {
            action  : 'add_node',
            node_id : nodeId,
            addr
        };

        const resp = await this.#sendAdmin( req, 'AddNode' );
        const json = JSON.parse( resp.payload.toString( 'utf8' ) );
        const info = json.cluster_info;

        return {
            nodeId      : info?.node_id ?? nodeId,
            leader      : info?.leader,
            membership  : info?.membership ?? [],
            totalShards : info?.total_shards,
            shards      : info?.shards
        };
    }

    async removeNode( nodeId: number ): Promise<ClusterStatusResult>
    {
        const req =
        {
            action  : 'remove_node',
            node_id : nodeId
        };

        const resp = await this.#sendAdmin( req, 'RemoveNode' );
        const json = JSON.parse( resp.payload.toString( 'utf8' ) );
        const info = json.cluster_info;

        return {
            nodeId      : info?.node_id ?? nodeId,
            leader      : info?.leader,
            membership  : info?.membership ?? [],
            totalShards : info?.total_shards,
            shards      : info?.shards
        };
    }

    async createApiKey( options: CreateApiKeyOptions ): Promise<CreateApiKeyResult>
    {
        const req =
        {
            action      : 'create_api_key',
            name        : options.name,
            environment : options.environment ?? 'live',
            tenant_id   : options.tenantId ?? '*',
            role        : options.role ?? 'admin',
            permissions : options.permissions ?? []
        };

        const resp = await this.#sendAdmin( req, 'CreateApiKey' );
        const json = JSON.parse( resp.payload.toString('utf8') );

        return {
            apiKey : json.api_key,
            keyId  : json.key_id
        };
    }

    async revokeApiKey( idOrName: string, tenantId?: string ): Promise<void>
    {
        const req: Record<string, any> =
        {
            action     : 'revoke_api_key',
            id_or_name : idOrName
        };

        tenantId && ( req[ 'tenant_id' ] = tenantId );

        await this.#sendAdmin( req, 'RevokeApiKey' );
    }
}

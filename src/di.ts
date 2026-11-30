import {
  Module,
  OnApplicationShutdown,
  describeClass,
  type DynamicModule,
} from '@hyperts/di'
import { RedisClient } from './client/client.ts'
import type { RedisConfig } from './config.ts'
import { RedisPool, type RedisPoolConfig } from './pool/pool.ts'

export const REDIS_CLIENT: symbol = Symbol.for('hyper-redis:client')
export const REDIS_POOL: symbol = Symbol.for('hyper-redis:pool')

export class ManagedRedisLifecycle implements OnApplicationShutdown {
  private readonly client: RedisClient

  constructor(client: RedisClient) {
    this.client = client
  }

  async onApplicationShutdown(): Promise<void> {
    await this.client.close()
  }
}

describeClass(ManagedRedisLifecycle, {
  params: [REDIS_CLIENT],
  provides: [OnApplicationShutdown],
})

export class ManagedRedisPoolLifecycle implements OnApplicationShutdown {
  private readonly pool: RedisPool

  constructor(pool: RedisPool) {
    this.pool = pool
  }

  async onApplicationShutdown(): Promise<void> {
    await this.pool.close()
  }
}

describeClass(ManagedRedisPoolLifecycle, {
  params: [REDIS_POOL],
  provides: [OnApplicationShutdown],
})

export class RedisModule {
  static forRoot(config?: RedisConfig): DynamicModule {
    return {
      module: RedisModule,
      providers: [
        {
          provide: REDIS_CLIENT,
          useFactory: (): RedisClient => new RedisClient(config),
        },
        ManagedRedisLifecycle,
      ],
      exports: [REDIS_CLIENT],
    }
  }

  static forPool(config?: RedisPoolConfig): DynamicModule {
    return {
      module: RedisModule,
      providers: [
        {
          provide: REDIS_POOL,
          useFactory: (): RedisPool => new RedisPool(config),
        },
        ManagedRedisPoolLifecycle,
      ],
      exports: [REDIS_POOL],
    }
  }
}

Module({})(RedisModule)

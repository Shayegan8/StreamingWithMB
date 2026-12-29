import net from 'net'
import crypto from 'crypto'
import { exit } from 'process'
import { Redis } from 'ioredis'
import PQueue from 'p-queue'
import config from "../config.json" with {type: 'json'}
import { S3Client as S3Light } from '@bradenmacdonald/s3-lite-client'
import { DeleteObjectCommand, DeleteObjectsCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client, type GetObjectCommandOutput } from '@aws-sdk/client-s3'
import { buildQueryString } from '@smithy/querystring-builder'
import { Impit } from 'impit'
import { Readable } from 'stream'
import { HttpResponse } from '@smithy/protocol-http'
import dgram from 'node:dgram'
const mode = config.mode

const impit = new Impit({ browser: 'chrome' })

class ImpitHandler {
    metadata = { handlerProtocol: 'http/1.1' }

    async handle(request: any): Promise<{ response: HttpResponse }> {
        const { protocol, hostname, port, path, query, method, headers, body } = request

        // Use the SDK's own query builder so the encoding matches what it signed
        const qs = buildQueryString(query ?? {})
        const url = `${protocol}//${hostname}${port ? `:${port}` : ''}${path}${qs ? `?${qs}` : ''}`

        // Keep only the headers that were signed (plus Authorization), so SDK-only
        // headers like user-agent don't leak. Let impit set Host/Content-Length/etc.
        const signedList: string[] = (headers.authorization?.match(/SignedHeaders=([^,]+)/)?.[1] ?? '').split(';')
        const out: Record<string, string> = {}
        for (const [k, v] of Object.entries<string>(headers)) {
            const lk = k.toLowerCase()
            if (lk === 'host' || lk === 'content-length') continue
            if (lk === 'authorization' || signedList.includes(lk)) out[k] = v
        }

        // Body can be string, Uint8Array or a stream
        let payload: string | Uint8Array | undefined = body
        if (body && typeof body !== 'string' && !(body instanceof Uint8Array))
            payload = Buffer.concat(await Readable.from(body).toArray())

        const res = await impit.fetch(url, { method, headers: out, body: payload as any })
        const respHeaders: Record<string, string> = {}
        res.headers.forEach((v: string, k: string) => (respHeaders[k] = v))
        const buf = Buffer.from(await res.arrayBuffer())

        return {
            response: new HttpResponse({
                statusCode: res.status,
                reason: res.statusText,
                headers: respHeaders,
                body: Readable.from(buf),
            }),
        }
    }

    updateHttpClientConfig() { }
    httpHandlerConfigs() { return {} }
}

const sclient = new S3Light({
    endPoint: config.endpointUrl,
    region: config.zone,
    accessKey: config.accessKey,
    bucket: config.bucket,
    pathStyle: config.pathstyle,
    secretKey: config.secretKey
})

const makeS3 = () => new S3Client({
    region: config.zone,
    endpoint: config.endpointUrl,
    credentials: {
        accessKeyId: config.accessKey,
        secretAccessKey: config.secretKey,
    },
    requestHandler: new ImpitHandler(),
    retryMode: 'adaptive',
    maxAttempts: 8,
    forcePathStyle: config.pathstyle
})
const justForDelete = makeS3()
const s3g = makeS3()

function uuidToBuffer(uuid: string) {
    return Buffer.from(uuid.replace(/-/g, ''), 'hex');
}

function getUdpHandle(sock: any): {
    recvStart(): number;
    recvStop(): number;
    bind(ip: string, port: number, flags: number): number;
    bind6(ip: string, port: number, flags: number): number;
    send(req: unknown, list: Buffer[], count: number, port: number, ip: string, hasCallback: boolean): number;
    close(callback?: () => void): void;
    getpeername(out: Record<string, unknown>): number;
    getsockname(out: Record<string, unknown>): number;
    setTTL(ttl: number): number;
    setBroadcast(flag: number): number;
    setMulticastTTL(ttl: number): number;
    setMulticastLoopback(flag: number): number;
    addMembership(multicastAddr: string, interfaceAddr?: string): number;
    dropMembership(multicastAddr: string, interfaceAddr?: string): number;
    fd: number;
} {
    const stateSymbol = Object.getOwnPropertySymbols(sock).find(
        (sym) => sym.description === 'state symbol'
    );
    return sock[stateSymbol!]?.handle;
}

const getObj = async (k: string) => {
    if (config.minimalClient) {
        const data = await sclient.getObject(k)
        return Buffer.from(await data.arrayBuffer())
    } else {
        const data = await s3g.send(new GetObjectCommand({ Bucket: bucketName, Key: k }))
        return Buffer.from(await data.Body!.transformToByteArray())
    }
}
const putObj = async (k: string, body: any) => {
    if (config.minimalClient) await sclient.putObject(k, body)
    else await s3g.send(new PutObjectCommand({ Bucket: bucketName, Key: k, ACL: 'private', Body: body }))
}
const delObj = async (k: string) => {
    if (config.minimalClient) await sclient.deleteObject(k)
    else await s3g.send(new DeleteObjectCommand({ Bucket: bucketName, Key: k }))
}

const makeRedis = () => config.tls == "" ? new Redis(config.connstring, {
    maxRetriesPerRequest: null,
    keepAlive: 10000
}) : new Redis(config.connstring, {
    maxRetriesPerRequest: null,
    keepAlive: 10000,
    tls: { servername: config.tls }
})

if (config.delete && mode == "s3") {
    const pq = new PQueue({ concurrency: 1 })
    setInterval(async () => {
        await pq.add(async () => {
            try {
                if (config.minimalClient) {
                    await Promise.all(config.prefixes.map(async (key) => {
                        const ls = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/dead/` }), (entry) => entry.key.split('/')![2]!)
                        const ls2 = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/informs/` }), (entry) => entry.key)
                        await Promise.all(ls2.map(async (k) => await sclient.deleteObject(k)))
                        logger("hmm")
                        if (!ls.length)
                            return
                        else
                            logger(`Collecting garbage`, "info")
                        await Promise.all(ls.map(async key1 => {
                            const lsAppServer = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/appserver,${key1}/` }), (entry) => entry.key.split('/')![2]!)
                            await Promise.all(lsAppServer.map(async appServerSeq =>
                                await sclient.deleteObject(`${key}/appserver,${key1}/${appServerSeq}`)))
                            const lsProxy = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/proxy,${key1}/` }), (entry) => entry.key.split('/')![2]!)
                            await Promise.all(lsProxy.map(async proxySeq =>
                                await sclient.deleteObject(`${key}/proxy,${key1}/${proxySeq}`)))
                            const lsProxyBand = await Array.fromAsync(sclient.listObjects({ prefix: `${key}/proxyband,${key1}/` }), (entry) => entry.key.split('/')![2]!)
                            await Promise.all(lsProxyBand.map(async proxyBandSeq =>
                                await sclient.deleteObject(`${key}/proxyband,${key1}/${proxyBandSeq}`)))
                            await sclient.deleteObject(`${key}/dead/${key1}`)
                        }))
                    }))
                } else {
                    await Promise.all(config.prefixes.map(async (key) => {
                        const ls = await justForDelete.send(new ListObjectsV2Command({
                            Bucket: bucketName,
                            Prefix: `${key}/dead/`,
                        }))
                        if (!ls.Contents?.length)
                            return
                        else
                            logger("Collecting garbage", "info")
                        const ls2 = await justForDelete.send(new ListObjectsV2Command({
                            Bucket: bucketName,
                            Prefix: `${key}/informs/`,
                        }))
                        const informsContents = ls2.Contents?.map(key1 => ({ Key: key1.Key! }))
                        try {
                            if (informsContents && informsContents.length > 0)
                                if (!config.deleteManual)
                                    await justForDelete.send(
                                        new DeleteObjectsCommand({
                                            Bucket: bucketName,
                                            Delete: {
                                                Objects: informsContents
                                            },
                                        })
                                    )
                                else
                                    Promise.all(informsContents.map(async (key) => {
                                        await justForDelete.send(new DeleteObjectCommand({
                                            Bucket: bucketName,
                                            Key: key.Key
                                        }))
                                    }))
                            logger(`Deleted ${ls2.Contents?.length} inform objects`, "info")
                        } catch (e) {
                            logger("Failed to delete with DeleteObjectsCommand", "info")
                            logger(e as any)
                        }
                        await Promise.all(ls.Contents.map((async (_objectUUID) => {
                            const deadUUID = _objectUUID.Key?.split('/')![2]!
                            const lsAppServer = await justForDelete.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: `${key}/appserver,${deadUUID}/`,
                            }))
                            logger(`${lsAppServer.Contents}`)
                            const lsProxy = await justForDelete.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: `${key}/proxy,${deadUUID}/`,
                            }))
                            const lsProxyBand = await justForDelete.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: `${key}/proxyband,${deadUUID}/`,
                            }))
                            const appServerContents = lsAppServer.Contents?.map(key => ({ Key: key.Key! }))
                            const proxyContents = lsProxy.Contents?.map(key => ({ Key: key.Key! }))
                            const proxyBandContents = lsProxyBand.Contents?.map(key => ({ Key: key.Key! }))
                            try {
                                if (proxyBandContents && proxyBandContents.length > 0)
                                    if (!config.deleteManual) {
                                        await justForDelete.send(
                                            new DeleteObjectsCommand({
                                                Bucket: bucketName,
                                                Delete: {
                                                    Objects: proxyBandContents
                                                },
                                            })
                                        )
                                    }
                                    else
                                        await Promise.all(proxyBandContents.map(async (key) => {
                                            await justForDelete.send(new DeleteObjectCommand({
                                                Bucket: bucketName,
                                                Key: key.Key
                                            }))
                                        }))
                                if (appServerContents && appServerContents.length > 0)
                                    if (!config.deleteManual)
                                        await justForDelete.send(
                                            new DeleteObjectsCommand({
                                                Bucket: bucketName,
                                                Delete: {
                                                    Objects: appServerContents
                                                },
                                            })
                                        )
                                    else
                                        await Promise.all(appServerContents.map(async (key) => {
                                            await justForDelete.send(new DeleteObjectCommand({
                                                Bucket: bucketName,
                                                Key: key.Key
                                            }))
                                        }))
                                if (proxyContents && proxyContents.length > 0)
                                    if (!config.deleteManual)
                                        await justForDelete.send(
                                            new DeleteObjectsCommand({
                                                Bucket: bucketName,
                                                Delete: {
                                                    Objects: proxyContents
                                                },
                                            })
                                        )
                                    else
                                        await Promise.all(proxyContents.map(async (key) => {
                                            await justForDelete.send(new DeleteObjectCommand({
                                                Bucket: bucketName,
                                                Key: key.Key
                                            }))
                                        }))
                                await justForDelete.send(new DeleteObjectCommand({
                                    Bucket: bucketName,
                                    Key: _objectUUID.Key
                                }))
                                logger(`Deleted ${(proxyContents?.length ?? 0) + (appServerContents?.length ?? 0) + (proxyBandContents?.length ?? 0) + 1} objects after deleting informs`, "info")
                            } catch (e) {
                                logger("Failed to delete with DeleteObjectsCommand", "info")
                                logger(e as any)
                            }
                        })))
                    }))
                }
            } catch (e) {
                logger(`Loop deletion error ${e}`, "error")
            }
        })
    }, 2000)
}

const bucketName = config.bucket

let conn: Redis
if (mode == "redis")
    conn = makeRedis()

if (mode == "redis") {
    let intervQ = new PQueue({ concurrency: 1 })
    let time = crypto.randomInt(60000) % 30000 + 30001
    let newConn: Redis
    setInterval(async () => {
        intervQ.add(async () => {
            try {
                newConn = makeRedis()
                if (newConn.status != "ready")
                    await newConn.ping()
            } catch (e) {
                logger(`In interval this occurred ` + e as any, "error")
            }
        })
    }, time - 3000)
    setInterval(async () => {
        intervQ.add(() => {
            try {
                conn?.disconnect()
                conn = newConn
            } catch (e) {
                logger(`In interval this occurred ` + e as any, "error")
            }
        })
    }, time)
}

async function getConn() {
    try {
        if (conn?.status == "ready")
            return conn
        const connB = await new Promise<any>((resolve) => {
            conn!.on('ready', () => resolve(false))
            conn!.on('error', (e) => resolve(e))
        })
        if (connB) {
            logger("Connectivity issue", "error")
            conn = makeRedis()
            await new Promise((resolve) => setTimeout(resolve, 1000))
            return getConn()
        }
        return conn
    } catch (e) {
        logger("Null problem retrying", "error")
        await new Promise((resolve) => setTimeout(resolve, 1000))
        return getConn()
    }
}


if (mode == "redis" && config.pingAllT)
    try {
        await redisOp((c) => c!.ping())
    } catch (e) {
        logger(`conn ping error: ${e}`, "error")
    }


function logger(param: string, type?: string) {
    if (!config.logger)
        return
    const date = new Date(Date.now())
    console.log(type == "info" ? `[\x1b[33mINFO\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}`
        : (type == "error" ? `[\x1b[31mERR\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}` : param))
}

async function redisOp<T>(fn: (c: Redis | null) => Promise<T>): Promise<T> {
    let lastErr: unknown
    for (let i = 0; i < 6; i++) {
        try {
            const c = await getConn()
            return await fn(c)
        } catch (e: any) {
            if (e?.message === 'Connection is closed.' || e?.code === 'NR_CLOSED') {
                lastErr = e
                await new Promise(r => setTimeout(r, 100 * (i + 1)))
                continue
            }
            throw e
        }
    }
    throw lastErr
}

let serverPublicPKey: crypto.KeyObject
let symmetricKey = mode == "http" ? Buffer.from(config.symmetricKey, "hex") : undefined
const symmetricKeyQueue = new PQueue({ concurrency: 1 })
const serverPublicPKeyQueue = new PQueue({ concurrency: 1 })
let ready = false
const waiters: Array<() => void> = []
function keyReady(): Promise<void> {
    if (ready) return Promise.resolve()
    return new Promise<void>((r) => waiters.push(r))
}

function signalKeyReady(): void {
    ready = true
    const ws = waiters.splice(0)
    for (const w of ws) w()
}

function resetKeyReady(): void {
    ready = false
}
setImmediate(async () => {
    while (true) {
        try {
            logger("Waiting for PKey", "info")
            resetKeyReady()
            const key = crypto.generateKeyPairSync('x25519')
            const clientPubRaw = Buffer.from(key.publicKey.export({ format: 'jwk' }).x!, 'base64url')
            if (mode == "redis") {
                const conn1 = makeRedis()
                try {
                    const uid = crypto.randomBytes(16)
                    const randomBuffer = crypto.randomBytes(16)
                    const hmacOfRandomBuffer = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256, 'base64')).update(randomBuffer).digest()
                    await conn1.lpush(`pkeyHandshake/${config.prefix}`, Buffer.concat([uid, randomBuffer]))
                    const handshakeAnswer = (await conn1.brpopBuffer(`pkeyHandshake/${config.prefix}/${uid.toString('hex')}`, 0))?.[1]!
                    if (!handshakeAnswer || handshakeAnswer.length !== 48) {
                        logger("Bad/missing pkeyHandshake2 payload (want 48 bytes), got " + handshakeAnswer?.length, "error")
                        continue
                    }

                    if (!crypto.timingSafeEqual(hmacOfRandomBuffer, handshakeAnswer.subarray(16))) {
                        logger("Returning")
                        continue
                    }
                    const makeServerBufferHmac = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256, 'base64')).update(handshakeAnswer.subarray(0, 16)).digest()
                    const secondRandomBuffer = crypto.randomBytes(16)
                    await conn1.lpush(`pkeyHandshake2/${config.prefix}/${uid.toString('hex')}`, Buffer.concat([secondRandomBuffer, clientPubRaw, makeServerBufferHmac]))
                    const secondHmacOfRandomBuffer = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256, 'base64')).update(secondRandomBuffer).digest()
                    const handshakeAnswer2 = (await conn1.brpopBuffer(`pkeyHandshake2A/${config.prefix}/${uid.toString('hex')}`, 0))?.[1]!
                    if (!handshakeAnswer2 || handshakeAnswer2.length !== 64) {
                        logger("Bad/missing pkeyHandshake2/uid payload (want 64 bytes), got " + handshakeAnswer?.length, "error")
                        continue
                    }
                    if (!crypto.timingSafeEqual(secondHmacOfRandomBuffer, handshakeAnswer2.subarray(0, 32))) {
                        logger("Returning")
                        continue
                    }
                    await serverPublicPKeyQueue.add(async () => serverPublicPKey = crypto.createPublicKey({
                        key: { kty: 'OKP', crv: 'X25519', x: handshakeAnswer2.subarray(32).toString('base64url') },
                        format: 'jwk',
                    }))
                    await symmetricKeyQueue.add(() => symmetricKey = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                        publicKey: serverPublicPKey, privateKey: key.privateKey
                    }), Buffer.from(config.hmacSHA256, 'base64'), secondHmacOfRandomBuffer, 32)))
                    signalKeyReady()
                    logger("Ready", "info")
                } finally {
                    conn1.disconnect()
                }
            } else {
                while (true) {
                    try {
                        const uid = crypto.randomBytes(16)
                        const randomBuffer = crypto.randomBytes(16)
                        const hmacOfRandomBuffer = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256, 'base64')).update(randomBuffer).digest()
                        await putObj(`pkeyHandshake/${config.prefix}`, Buffer.concat([uid, randomBuffer]))
                        let handshakeAnswer: Buffer | null = null
                        const wait2 = Date.now()
                        while (Date.now() - wait2 < 60000) {
                            try {
                                handshakeAnswer = await getObj(`pkeyHandshake/${config.prefix}/${uid.toString('hex')}`)
                                await delObj(`pkeyHandshake/${config.prefix}/${uid.toString('hex')}`)
                                break
                            } catch {
                                await new Promise(r => setTimeout(r, 1000))
                                continue
                            }
                        }

                        if (!handshakeAnswer || handshakeAnswer.length !== 48) {
                            logger("Bad/missing pkeyHandshake2 payload (want 48 bytes)", "error")
                            continue
                        }
                        if (!crypto.timingSafeEqual(hmacOfRandomBuffer, handshakeAnswer.subarray(16))) {
                            logger("Returning")
                            continue
                        }
                        const makeServerBufferHmac = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256, 'base64')).update(handshakeAnswer.subarray(0, 16)).digest()
                        const secondRandomBuffer = crypto.randomBytes(16)
                        await putObj(`pkeyHandshake2/${config.prefix}/${uid.toString('hex')}`, Buffer.concat([secondRandomBuffer, clientPubRaw, makeServerBufferHmac]))
                        const secondHmacOfRandomBuffer = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256, 'base64')).update(secondRandomBuffer).digest()
                        let handshakeAnswer2: Buffer | null = null
                        const wait3 = Date.now()
                        while (Date.now() - wait3 < 60000) {
                            try {
                                handshakeAnswer2 = await getObj(`pkeyHandshake2A/${config.prefix}/${uid.toString('hex')}`)
                                await delObj(`pkeyHandshake2A/${config.prefix}/${uid.toString('hex')}`)
                                break
                            } catch {
                                await new Promise(r => setTimeout(r, 1000))
                                continue
                            }
                        }

                        if (!handshakeAnswer2 || handshakeAnswer2.length !== 64) {
                            logger("Bad/missing pkeyHandshake2A payload (want 64 bytes)", "error")
                            continue
                        }
                        if (!crypto.timingSafeEqual(secondHmacOfRandomBuffer, handshakeAnswer2.subarray(0, 32))) {
                            logger("Returning")
                            continue
                        }

                        await serverPublicPKeyQueue.add(async () => serverPublicPKey = crypto.createPublicKey({
                            key: { kty: 'OKP', crv: 'X25519', x: handshakeAnswer2.subarray(32).toString('base64url') },
                            format: 'jwk',
                        }))
                        await symmetricKeyQueue.add(() => symmetricKey = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                            publicKey: serverPublicPKey, privateKey: key.privateKey
                        }), Buffer.from(config.hmacSHA256, 'base64'), secondHmacOfRandomBuffer, 32)))
                        signalKeyReady()
                        logger("Ready", "info")
                        break
                    } catch (e) {
                        logger(e as any)
                        await new Promise(r => setTimeout(r, 1000))
                    }
                }
            }
        } catch (e) {
            logger(e as any)
            continue
        }
        await new Promise((resolve) => setTimeout(resolve, 300000))
    }
})

function makeIv12Byte(n: bigint): Buffer {
    let v = n
    /**
    * server starts from maxint
    * client starts from 0
    */
    const alloced = Buffer.alloc(12)
    for (let i = 0; i < 12; i++) {
        alloced[i] = Number(v & 0xffn)
        v >>= 8n
    }
    return alloced
}

const popperBuffer = async (key: string, prefix: string, connectionID: string, abrt: AbortController, usingSymmetricKey: Buffer) => {
    let delay = 20
    for (let i = 0; i < 200; i++) {
        try {
            if (abrt.signal.aborted) {
                await putObj(`${prefix}/dead/${connectionID}`, "0")
                break
            }
            return await getObj(key)
        } catch (e) {
            await new Promise(r => setTimeout(r, delay))
            delay = Math.min(delay * 2, 500)
        }
    }
}

const bandwidthChange = (rtt: { rtt: number }, prefix: string, rttQueue: PQueue, max: { bandwidth: number }, connectionID: string, dstaddr: string, inSeq: string, dstport: string, response: Uint8Array<ArrayBufferLike>) => {
    rttQueue.add(() => {
        const meseaured = Date.now() - rtt.rtt
        rtt.rtt = Date.now()
        if ((meseaured) > 4000) {
            max.bandwidth -= (1024 * 100)
            max.bandwidth = Math.max(max.bandwidth, 64 * 1024)
        } else {
            max.bandwidth += (1024 * 100)
            max.bandwidth = Math.max(100 * 1024, max.bandwidth)
        }
        logger(`RTT ${connectionID}-${dstaddr}:${dstport} = ${String(Math.fround(meseaured / (1000))).slice(0, 5)}s for received packet with length of ${Math.fround(response.length / (1024 * 1024))}mb`, "info")
        if (mode == "s3")
            if (config.minimalClient)
                sclient.putObject(`${prefix}/proxyband,${connectionID}/${inSeq}`, Buffer.from(`${max.bandwidth}`))
            else
                s3g.send(new PutObjectCommand({
                    Bucket: bucketName,
                    Key: `${prefix}/proxyband,${connectionID}/${inSeq}`,
                    ACL: 'private',
                    Body: Buffer.from(`${max.bandwidth}`),
                })).catch((reason) => {
                    logger(`Problem with pushing batch after informing ${reason}`, "error")
                })
    })
}

const server = net.createServer((socket) => {
    let httpAborter: AbortController | null = null
    socket.setTimeout(60000)
    socket.once('data', (data1: Buffer) => {
        if (data1[0] != 0x05)
            return socket.end()
        const packet_l = data1.length
        if (packet_l >= 3) { // VER
            const reply = Buffer.alloc(2)
            reply[0] = 0x05 // VER
            reply[1] = 0x00 // NO AUTHENTICATION REQUIRED ONLY
            socket.write(reply)
        }
        socket.once('data', async (data: Buffer) => {
            if (data[2] == 0x00 && data.length >= 10) {
                // DST.ADDR, DST.PORT
                let DSTADDR: string
                let DSTPORT
                let portOffset
                switch (data[3]) { // ATYP
                    case 0x01: // IPv4
                        DSTADDR = [data[4], data[5], data[6], data[7]].join('.')
                        portOffset = 8
                        break
                    case 0x03: // DOMAINNAME
                        const numberOfBytes = data.readUInt8(4)
                        DSTADDR = data.subarray(5, 5 + numberOfBytes).toString()
                        portOffset = 5 + numberOfBytes
                        break
                    case 0x04: // IPv6
                        let IPv6: string[] = []
                        for (let i = 4; i < 20; i += 2)
                            IPv6.push(data.readUInt16BE(i).toString(16))
                        DSTADDR = IPv6.join(':')
                        portOffset = 20
                        break
                    default:
                        return
                }
                DSTPORT = data.readUInt16BE(portOffset)
                const ATYP = data[3]
                const CMD = data[1]
                logger(`ATYP: ${Buffer.from(ATYP.toString()).toString('binary')}, Address: ${DSTADDR}:${DSTPORT}`, "info")
                logger(`CMD: ${CMD}`, "info")
                // We have CONNECT and UDP ASSOCIATION 
                let pqueue = new PQueue({ concurrency: 1 })
                let buff: Buffer[] = []
                let timejerk: NodeJS.Timeout
                let rttObject = { rtt: 0 }
                const rttQueue = new PQueue({ concurrency: 1 })
                let max = { bandwidth: 512 * 1024 }
                let inSeq = "0"
                let inatervo: NodeJS.Timeout | null
                let clientIv = 0n
                let clientAIv = 0n
                const clientIvQueue = new PQueue({ concurrency: 1 })
                const clientAIvQueue = new PQueue({ concurrency: 1 })
                let serverIv = (0n << 96n) - 1n
                const serverIVQueue = new PQueue({ concurrency: 1 })
                const { publicKey, privateKey } = crypto.generateKeyPairSync('x25519')
                let connectionID = crypto.randomUUID()
                await keyReady()
                let msgg: Buffer
                const dh: { dh: Buffer } = { dh: Buffer.from("") }
                let usingSymmetricKey1: Buffer
                let usingSymmetricKeyACK: Buffer
                await serverPublicPKeyQueue.add(() => {
                    msgg = Buffer.from(`${DSTADDR},${DSTPORT},${ATYP},${publicKey.export({ format: 'jwk' }).x!}`)
                    dh.dh = crypto.diffieHellman({
                        publicKey: serverPublicPKey, privateKey: privateKey
                    })
                    usingSymmetricKey1 = Buffer.from(crypto.hkdfSync('sha256', dh.dh, Buffer.from(config.hmacSHA256, 'base64'), `normal${connectionID}`, 32))
                    usingSymmetricKeyACK = Buffer.from(crypto.hkdfSync('sha256', dh.dh, Buffer.from(config.hmacSHA256, 'base64'), `ack${connectionID}`, 32))
                })
                let cipher: crypto.CipherCCM
                const siv = crypto.randomBytes(12)
                await symmetricKeyQueue.add(() => {
                    cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey!, siv)
                })
                cipher!.setAAD(uuidToBuffer(connectionID), {
                    plaintextLength: msgg!.byteLength
                })
                const encryptedMsg = Buffer.concat([cipher!.update(msgg!), cipher!.final()])
                const tag = cipher!.getAuthTag()
                if (mode == "http") {
                    const shit = Buffer.concat([siv, tag, uuidToBuffer(connectionID), encryptedMsg])
                    for (let i = 0; i != 20; i++) {
                        const req = await impit.fetch(`https://${config.hostname}/inform`, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/octet-stream',
                                'Content-Length': `${shit.length}`
                            },
                            body: shit
                        })

                        if (req.status == 203) {
                            await new Promise<void>((resolve) => setTimeout(resolve, 100))
                            continue
                        } else {
                            break
                        }
                    }
                } else if (mode == "redis") {
                    await redisOp((c) => c!.lpush(`inform${config.prefix}`, Buffer.concat([siv, tag, uuidToBuffer(connectionID), encryptedMsg])))
                } else {
                    const key = crypto.randomBytes(10).toString('hex')
                    await putObj(`${config.prefix}/informs/${key}`, Buffer.concat([siv, tag, uuidToBuffer(connectionID), encryptedMsg])).catch((reason) => {
                        logger(`Problem with pushing informing ${connectionID}:${DSTADDR}:${DSTPORT} ${reason}`, "error")
                    })
                }
                let outSeq = "0"
                let udpListener: dgram.Socket
                if (mode == "redis")
                    inatervo = setInterval(async () => {
                        const useBand: { band: number } = { band: 0 }
                        await rttQueue.add(() => {
                            useBand.band = max.bandwidth
                        })
                        const msgACK = Buffer.from(`${useBand.band}`, 'binary')
                        await clientAIvQueue.add(async () => {
                            const aiv = makeIv12Byte(clientAIv++)
                            const cipherACK = crypto.createCipheriv("aes-256-gcm", usingSymmetricKeyACK, aiv)
                            const encryptedMsgACK = Buffer.concat([cipherACK.update(msgACK), cipherACK.final()])
                            const tagACK = cipherACK.getAuthTag()
                            await redisOp((c) => c!.lpush(`${config.prefix}/ack,${connectionID}`, Buffer.concat([aiv, tagACK, encryptedMsgACK])))

                        })
                    }, 1000)
                let blconn: Redis

                const ctl = new AbortController()
                if (mode == "redis")
                    blconn = makeRedis()

                let pinger: NodeJS.Timeout | null
                if (mode == "redis" && config.pingAllT)
                    pinger = setInterval(async () => {
                        try {
                            await blconn!.ping()
                        } catch (e) {
                            logger("pinger: " + e, "info")
                            clearInterval(pinger!)
                            clearInterval(inatervo!)
                            clearImmediate(imedo)
                            socket.end()
                            if (CMD == 0x03) {
                                await new Promise<void>(async (resolve, reject) => {
                                    setTimeout(async () => {
                                        reject()
                                    }, 3000)
                                    await keyReady_()
                                    resolve()
                                })
                                try {
                                    udpListener?.close()
                                } catch (e) {
                                    logger(e as any, "error")
                                }
                            }
                        }
                    }, 10000)

                socket.on('error', async (e) => {
                    logger(`Client error: ${e as any}`, "error")
                    if (pinger)
                        clearInterval(pinger)
                    if (inatervo)
                        clearInterval(inatervo)
                    clearImmediate(imedo)
                    if (blconn)
                        blconn.disconnect()
                    if (CMD == 0x03) {
                        await new Promise<void>(async (resolve, reject) => {
                            setTimeout(async () => {
                                reject()
                            }, 3000)
                            await keyReady_()
                            resolve()
                        })
                        try {
                            udpListener?.close()
                        } catch (e) {
                            logger(e as any, "error")
                        }
                    }

                })

                socket.on('timeout', async () => {
                    if (CMD == 0x03) {
                        await new Promise<void>(async (resolve, reject) => {
                            setTimeout(async () => {
                                reject()
                            }, 3000)
                            await keyReady_()
                            resolve()
                        })
                        try {
                            udpListener?.close()
                        } catch (e) {
                            logger(e as any, "error")
                        }
                    }
                    if (pinger)
                        clearInterval(pinger)
                    if (inatervo)
                        clearInterval(inatervo)
                    clearImmediate(imedo)
                    if (blconn)
                        blconn.disconnect()
                })

                socket.on('end', async () => {
                    if (CMD == 0x03) {
                        await new Promise<void>(async (resolve, reject) => {
                            setTimeout(async () => {
                                reject()
                            }, 3000)
                            await keyReady_()
                            resolve()
                        })
                        try {
                            udpListener?.close()
                        } catch (e) {
                            logger(e as any, "error")
                        }
                    }
                    ctl.abort()
                    await pqueue.add(async () => {
                        logger(`Sending half close signal to proxy,${connectionID}:${DSTADDR}:${DSTPORT}`, "info")
                        const msg = Buffer.from('end', 'binary')
                        await clientIvQueue.add(async () => {
                            const iv = makeIv12Byte(clientIv)
                            const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                            const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                            const tag = cipher.getAuthTag()
                            if (mode == "http") {
                                httpAborter?.abort()
                                const shit = Buffer.concat([iv, tag, encryptedMsg])
                                await impit.fetch(`https://${config.hostname}/end`, {
                                    method: 'POST',
                                    headers: {
                                        'cd': connectionID,
                                        'Content-Type': 'application/octet-stream',
                                        'Content-Length': `${shit.length}`
                                    },
                                    body: shit
                                })
                            } else if (mode == "redis") {
                                redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                            } else {
                                try {
                                    await putObj(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg]))
                                    await putObj(`${config.prefix}/dead/${connectionID}`, "0")
                                } catch (e) {
                                    logger(`Problem within ${connectionID}:${DSTADDR}:${DSTPORT} => \n` + e as any, "error")
                                }
                            }
                        })
                        if (pinger)
                            clearInterval(pinger)
                        if (inatervo)
                            clearInterval(inatervo)
                        clearImmediate(imedo)
                        if (mode == "s3")
                            ctl.abort()
                        if (blconn)
                            blconn.disconnect()
                    })
                })

                if (mode == "redis")
                    blconn!.on('error', async () => {
                        logger("blconn error event: " + connectionID, "error")
                        clearInterval(pinger!)
                        clearInterval(inatervo!)
                        clearImmediate(imedo)
                        blconn!.disconnect(false)
                        if (CMD == 0x03) {
                            await new Promise<void>(async (resolve, reject) => {
                                setTimeout(async () => {
                                    reject()
                                }, 3000)
                                await keyReady_()
                                resolve()
                            })
                            try {
                                udpListener?.close()
                            } catch (e) {
                                logger(e as any, "error")
                            }
                        }
                        socket.end()
                    })
                let ready_ = false
                const waiters_: Array<() => void> = []
                function keyReady_(): Promise<void> {
                    if (ready_) return Promise.resolve()
                    return new Promise<void>((r) => waiters_.push(r))
                }

                function signalKeyReady_(): void {
                    ready_ = true
                    const ws = waiters_.splice(0)
                    for (const w of ws) w()
                }
                const udpAddressObj: { addr?: net.AddressInfo } = {}

                const imedo = setImmediate(async () => {
                    while (!ctl.signal.aborted) {
                        try {
                            let response: ArrayBuffer | Uint8Array<ArrayBufferLike> | undefined
                            if (blconn)
                                response = (await blconn.brpopBuffer(`${config.prefix}/appserver,${connectionID}/${outSeq}`, 0))?.[1]
                            else if (mode == "s3") {
                                response = await popperBuffer(`${config.prefix}/appserver,${connectionID}/${outSeq}`, config.prefix, connectionID, ctl, usingSymmetricKey1)
                            } else { // https -> http
                                const useBand: { band: number } = { band: max.bandwidth }
                                await rttQueue.add(() => rttObject.rtt = Date.now())
                                const res = await impit.fetch(`http://${config.hostname}:8000/dc`, {
                                    method: "GET",
                                    headers: {
                                        'cd': connectionID,
                                        'bd': `${useBand.band}`,
                                    }
                                })

                                if (!res.ok)
                                    ctl.abort()
                                response = Buffer.from(await res.arrayBuffer())
                                if (!response.length) {
                                    await new Promise<void>((resolve) => {
                                        setTimeout(resolve, 500)
                                    })
                                    continue
                                }
                            }
                            if (!response?.length) {
                                logger(`server chunk for ${connectionID}:${DSTADDR}:${DSTPORT} is null`, "info")
                                if (pinger)
                                    clearInterval(pinger)
                                if (inatervo)
                                    clearInterval(inatervo)
                                clearImmediate(imedo)
                                if (blconn)
                                    blconn.disconnect()
                                if (mode == "s3") {
                                    ctl.abort()
                                } else if (mode == "redis") {
                                    await clientIvQueue.add(() => {
                                        const msg = Buffer.from('end', 'binary')
                                        const iv = makeIv12Byte(clientIv++)
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag();
                                        redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                                    })
                                }
                                if (CMD == 0x03) {
                                    await new Promise<void>(async (resolve, reject) => {
                                        setTimeout(async () => {
                                            reject()
                                        }, 3000)
                                        await keyReady_()
                                        resolve()
                                    })
                                    try {
                                        udpListener?.close()
                                    } catch (e) {
                                        logger(e as any, "error")
                                    }
                                }
                                socket.end()
                                break
                            }
                            bandwidthChange(rttObject, config.prefix, rttQueue, max, connectionID, DSTADDR, inSeq, `${DSTPORT}`, response)
                            const extractIv = response!.subarray(0, 12)
                            let endit = false
                            await serverIVQueue.add(() => {
                                if (makeIv12Byte(serverIv).equals(extractIv))
                                    serverIv -= 1n
                                else
                                    endit = true
                            })
                            if (endit) {
                                logger(`This iv isnt fine for ${connectionID}:${DSTADDR}:${DSTPORT}, this might be an attack attempt`, "error")
                                if (pinger)
                                    clearInterval(pinger)
                                if (inatervo)
                                    clearInterval(inatervo)
                                clearImmediate(imedo)
                                if (blconn)
                                    blconn.disconnect()
                                if (mode == "s3") {
                                    ctl.abort()
                                } else if (mode == "redis") {
                                    await clientIvQueue.add(() => {
                                        const msg = Buffer.from('end', 'binary')
                                        const iv = makeIv12Byte(clientIv++)
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag();
                                        redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                                    })
                                }
                                if (CMD == 0x03) {
                                    await new Promise<void>(async (resolve, reject) => {
                                        setTimeout(async () => {
                                            reject()
                                        }, 3000)
                                        await keyReady_()
                                        resolve()
                                    })
                                    try {
                                        udpListener?.close()
                                    } catch (e) {
                                        logger(e as any, "error")
                                    }
                                }
                                break
                            }
                            const tag = response!.subarray(12, 28)
                            const encryptedChunk = response!.subarray(28)
                            const decipher = crypto.createDecipheriv("aes-256-gcm", usingSymmetricKey1, extractIv)
                            decipher.setAuthTag(tag)
                            let decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                            let version: string | null
                            version = decryptedChunk.subarray(0, 10).toString('hex')
                            outSeq = version
                            const realMsg = decryptedChunk.subarray(10)
                            if (!Buffer.from('end', 'binary').compare(decryptedChunk)) {
                                logger(`server chunk for${connectionID}:${DSTADDR}:${DSTPORT} is null`, "info")
                                if (pinger)
                                    clearInterval(pinger)
                                if (inatervo)
                                    clearInterval(inatervo)
                                clearImmediate(imedo)
                                if (blconn)
                                    blconn.disconnect()
                                if (mode == "s3") {
                                    ctl.abort()
                                } else {
                                    clientIvQueue.add(() => {
                                        const msg = Buffer.from('end', 'binary')
                                        const iv = makeIv12Byte(clientIv++)
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag();
                                        redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                                    })
                                }
                                if (CMD == 0x03) {
                                    await new Promise<void>(async (resolve, reject) => {
                                        setTimeout(async () => {
                                            reject()
                                        }, 3000)
                                        await keyReady_()
                                        resolve()
                                    })
                                    try {
                                        udpListener?.close()
                                    } catch (e) {
                                        logger(e as any, "error")
                                    }
                                }
                                socket.end()
                                break
                            }
                            decryptedChunk = realMsg

                            CMD == 0x01 ? socket?.write(decryptedChunk) : udpListener.send(decryptedChunk, udpAddressObj.addr!.port, udpAddressObj.addr!.address)
                        } catch (error) {
                            logger(error as any, "error")
                            if (mode == "redis") {
                                clearInterval(pinger!)
                                clientIvQueue.add(() => {
                                    const msg = Buffer.from('end', 'binary')
                                    const iv = makeIv12Byte(clientIv++)
                                    const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                    const tag = cipher.getAuthTag()
                                    redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                                })
                            } else if (mode == "s3") {
                                await clientIvQueue.add(async () => {
                                    try {
                                        const iv = makeIv12Byte(clientIv++)
                                        const msg = Buffer.from('end', 'binary')
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        if (config.minimalClient) {
                                            await sclient.putObject(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg]))
                                        } else {
                                            await s3g.send(new PutObjectCommand({
                                                Bucket: bucketName,
                                                Key: `${config.prefix}/proxy,${connectionID}/${inSeq}`,
                                                ACL: 'private',
                                                Body: Buffer.concat([iv, tag, encryptedMsg]),
                                            }))
                                        }
                                    } catch (e) {
                                        logger("Problem with s3g " + e, "error")
                                    }
                                })
                            } else {
                                await clientIvQueue.add(async () => {
                                    const msg = Buffer.from('end', 'binary')
                                    const iv = makeIv12Byte(clientIv++)
                                    const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                    const tag = cipher.getAuthTag()
                                    const shit = Buffer.concat([iv, tag, encryptedMsg])
                                    await impit.fetch(`https://${config.hostname}/end`, {
                                        method: 'POST',
                                        headers: {
                                            'cd': connectionID,
                                            'Content-Type': 'application/octet-stream',
                                            'Content-Length': `${shit.length}`
                                        },
                                        body: shit
                                    })
                                })
                            }
                            if (inatervo)
                                clearInterval(inatervo)
                            clearImmediate(imedo)
                            if (CMD == 0x03) {
                                await new Promise<void>(async (resolve, reject) => {
                                    setTimeout(async () => {
                                        reject()
                                    }, 3000)
                                    await keyReady_()
                                    resolve()
                                })
                                try {
                                    udpListener?.close()
                                } catch (e) {
                                    logger(e as any, "error")
                                }
                            }
                            socket.end()
                            break
                        }
                    }
                })
                switch (CMD) {
                    case 0x01:
                        signalKeyReady_()
                        socket.on('data', (data: Buffer) => {
                            if (timejerk)
                                clearTimeout(timejerk)
                            pqueue.add(() => {
                                buff.push(data)
                            })
                            socket.pause()
                            timejerk = setTimeout(async () => {
                                pqueue.add(async () => {
                                    let msg: Buffer<ArrayBuffer> | null
                                    let newVersion: Buffer
                                    const iv = makeIv12Byte(clientIv++)
                                    if (mode == "http") {
                                        msg = Buffer.concat(buff)
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        if (!httpAborter)
                                            httpAborter = new AbortController()
                                        const useBand: { band: number } = { band: 0 }
                                        await rttQueue.add(() => {
                                            useBand.band = max.bandwidth
                                            rttObject.rtt = Date.now()
                                        })
                                        const shit = Buffer.concat([iv, tag, encryptedMsg])
                                        for (let i = 0; !httpAborter.signal.aborted && i != 20; i++) {
                                            const req = await impit.fetch(`https://${config.hostname}/dc`, {
                                                headers: {
                                                    'cd': connectionID,
                                                    'bd': `${useBand.band}`,
                                                    'Content-Type': 'application/octet-stream',
                                                    'Content-Length': `${shit.length}`
                                                },
                                                method: 'POST',
                                                body: shit
                                            })

                                            if (req.status == 203) {
                                                await new Promise<void>((resolve) => setTimeout(resolve, 100))
                                                continue
                                            } else {
                                                break
                                            }
                                        }
                                    } else {
                                        const concatious = Buffer.concat(buff)
                                        const preMsg = Buffer.alloc(10 + concatious.length)
                                        await clientIvQueue.add(async () => {
                                            const jerk = crypto.randomBytes(10)
                                            newVersion = jerk
                                            jerk.copy(preMsg, 0)
                                            concatious.copy(preMsg, 10, 0)
                                            msg = preMsg
                                            const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                            const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                            const tag = cipher.getAuthTag()
                                            if (mode == "redis") {
                                                await rttQueue.add(() => rttObject.rtt = Date.now())
                                                await redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                                                inSeq = newVersion!.toString('hex')
                                            } else {
                                                await rttQueue.add(() => rttObject.rtt = Date.now())
                                                await putObj(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])).catch((e) => {
                                                    logger(`Problem with pushing batch after informing for ${connectionID}:${DSTADDR}:${DSTPORT} => \n` + e as any, "error")
                                                })
                                                rttQueue.add(() => {
                                                    logger(`It took ${Date.now() - rttObject.rtt}ms for pushing batch`, "info")
                                                })
                                                inSeq = newVersion!.toString('hex')
                                            }
                                            buff = []
                                        })
                                    }
                                }).finally(() => socket.resume())
                            }, 100)
                        })
                        const server_reply = Buffer.alloc(10)
                        server_reply[0] = 0x05 // VER
                        server_reply[1] = 0x00 // REP
                        server_reply[2] = 0x00 // RSV
                        server_reply[3] = 0x01 // others are 0 meaning im telling the local server is listening on localhost, which is not (127.0.0.1)
                        socket.write(server_reply)
                        logger(`CONNECT done for ${connectionID} with ${DSTADDR} destination`, "info")
                        break
                    case 0x03:
                        udpListener = dgram.createSocket('udp4')
                        logger(`Binding UDP LISTENER for ${connectionID}-${DSTADDR}-${DSTPORT}`, "info")
                        try {
                            await new Promise<void>((resolve, reject) => {
                                udpListener.once('error', reject)
                                udpListener.bind(0, '127.0.0.1', () => {
                                    udpListener.off('error', reject)
                                    resolve()
                                })
                            })
                        } catch (e) {
                            logger(`UDP bind failed: ${e}`, "error")
                            socket.end()
                            break
                        }
                        const server_reply1 = Buffer.alloc(10)
                        server_reply1[0] = 0x05 // VER
                        server_reply1[1] = 0x00 // REP
                        server_reply1[2] = 0x00 // RSV
                        server_reply1[3] = 0x01
                        server_reply1.set([127, 0, 0, 1], 4)
                        server_reply1.writeUInt16BE(udpAddressObj.addr!.port, 8)
                        socket.write(server_reply1)
                        logger(`UDP ASSOCIATION done for ${connectionID} with ${DSTADDR} destination`, "info")
                        udpListener.on('message', async (m, rinfo) => { // Front api should handle this but we have this too
                            udpAddressObj.addr ??= rinfo
                            if (rinfo.port !== udpAddressObj.addr.port || rinfo.address !== udpAddressObj.addr.address)
                                return
                            if (m[2] != 0x00) {
                                logger(`This proxy dosent support FRAG != 0x00, ${connectionID}-${DSTADDR}-${DSTPORT}`, "info")
                                return
                            }
                            getUdpHandle(udpListener).recvStop()
                            let newVersion: Buffer
                            const preMsg = Buffer.alloc(10 + 16 + m.length)
                            await clientIvQueue.add(async () => {
                                const iv = makeIv12Byte(clientIv++)
                                const jerk = crypto.randomBytes(10)
                                newVersion = jerk
                                jerk.copy(preMsg, 0)
                                m.copy(preMsg, 10)
                                const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, iv)
                                const encryptedMsg = Buffer.concat([cipher.update(preMsg), cipher.final()])
                                const tag = cipher.getAuthTag()
                                if (mode == "redis") {
                                    await rttQueue.add(() => rttObject.rtt = Date.now())
                                    await redisOp((c) => c!.lpush(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])))
                                    inSeq = newVersion!.toString('hex')
                                } else {
                                    await rttQueue.add(() => rttObject.rtt = Date.now())
                                    await putObj(`${config.prefix}/proxy,${connectionID}/${inSeq}`, Buffer.concat([iv, tag, encryptedMsg])).catch((e) => {
                                        logger(`Problem with pushing batch after informing for ${connectionID}:${DSTADDR}:${DSTPORT} => \n` + e as any, "error")
                                    })
                                    rttQueue.add(() => {
                                        logger(`It took ${Date.now() - rttObject.rtt}ms for pushing batch`, "info")
                                    })
                                    inSeq = newVersion!.toString('hex')
                                }
                            })
                            getUdpHandle(udpListener).recvStart()
                        })
                        signalKeyReady_()
                        break
                    default:
                        break
                }
            }
        })
    })
})

if (mode == "redis" && config.pingAllT)
    setInterval(async () => {
        try {
            redisOp((c) => c!.ping())
        } catch (e) {
            logger("gPinger: " + e, "info")
        }
    }, 10000)

process.on('uncaughtException', (error) => {
    logger(`BIG ISSUE ${error.cause}:${error.message}:${error.name}`, "error")
    logger(error as any)
})

const finishCallback = async () => {
    logger("Stopping the server", "info")
    server.close()
    /*if (conn) {
        logger("Flushing all", "info")
        await conn.flushdb()
        await conn.flushall()
    }*/
    logger("Goodbye", "info")
    exit(0)
}

process.on('SIGTERM', async () => {
    await finishCallback()
})

process.on('SIGINT', async () => {
    await finishCallback()
})

logger("Listening on 1080", "info")
server.listen(1080, '127.0.0.1')

server.on('error', (error) => {
    logger(`Problem with connection with application server ${error.message}`, "error")
})
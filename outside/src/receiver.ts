import net, { Socket } from 'net'
import dns from 'dns/promises'
import { Redis } from 'ioredis'
import { exit } from 'process'
import PQueue, { PriorityQueue, type QueueAddOptions } from 'p-queue'
import crypto from 'node:crypto'
import { S3Client as S3Light } from '@bradenmacdonald/s3-lite-client'
import { DeleteObjectCommand, DeleteObjectsCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import https from 'https'
import http from 'http'

import config from "../config.json" with {type: 'json'}

const mode = config.mode

function bufferToUuid(buf: Buffer) {
    const hex = buf.toString('hex');
    return [
        hex.slice(0, 8),
        hex.slice(8, 12),
        hex.slice(12, 16),
        hex.slice(16, 20),
        hex.slice(20)
    ].join('-');
}


function logger(param: string, type?: string) {

    if (!config.logger)
        return
    const date = new Date(Date.now())
    console.log(type == "info" ? `[\x1b[33mINFO\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}`
        : (type == "error" ? `[\x1b[31mERR\x1b[0m] [\x1b[32m${mode}\x1b[0m] ${date.getHours()}:${date.getMinutes()}:${date.getSeconds()} ${param}` : param))
}

const workingDNSes = new Map<string, string>() // Map<address, ip>
let fastestDNSes = new Map<string, string>() //Map<address, fastest ip>

async function getFastestIP(address: string, port: number): Promise<string | undefined> {
    if (fastestDNSes.has(address))
        return fastestDNSes.get(address)
    try {
        const ipv4s = (await dns.resolve(address)).filter(x => x.includes('.'))
        if (ipv4s.length == 0)
            return undefined

        await new Promise<void>(async (resolve, reject) => {
            await Promise.all(ipv4s.map((ipv4) => new Promise<void>((done) => {
                const connection = net.createConnection(port, ipv4)
                const timeo = setTimeout(() => { connection.destroy(); done() }, 3000)
                connection.once('connect', () => {
                    clearTimeout(timeo)
                    connection.destroy()
                    if (!workingDNSes.has(address)) workingDNSes.set(address, ipv4)
                    resolve()
                    done()
                })
                connection.once('error', () => {
                    clearTimeout(timeo)
                    connection.destroy()
                    done()
                })
            })))
            reject()
        })

        if (workingDNSes.get(address))
            fastestDNSes.set(address, workingDNSes.get(address)!)
        return fastestDNSes.get(address)
    } catch (err) {
        return undefined
    }
}

async function readBlocking(sock: net.Socket, timeoutMs: number, buffass: Buffer[], pqueue: PQueue, length: number, finished: AbortController): Promise<Buffer | null> {
    const buffered: Buffer = sock.read()
    if (buffered !== null)
        return buffered

    return new Promise<Buffer | null>((resolve) => {
        let settled = false
        const finish = (v: Buffer | null) => {
            if (settled)
                return
            settled = true
            sock.off('readable', onReadable)
            sock.off('end', onEnd)
            sock.off('error', onError)
            clearTimeout(timer)
            resolve(v)
        }

        const onReadable = () => {
            const c = sock.read()
            if (c !== null) finish(c)
        }
        const onEnd = () => {
            const c = sock.read()
            finish(c)
        }
        const onError = () => finish(null)
        const timer = setTimeout(async () => {
            logger("Timeout has been reached")
            if (!length) {
                logger("Terminating for length's sake")
                finish(null)
                return
            }
            logger("Push the hell out of it")
            pqueue.add(() => {
                finished.abort()
            })
            finish(null)
        }, timeoutMs)
        sock.on('readable', onReadable)
        sock.once('end', onEnd)
        sock.once('error', onError)
    })
}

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

if (mode == "http") {
    const sockets = new Map<string, { socket: Socket | undefined, bandwidth?: number, assumedClientIv?: bigint }>()
    let symmetricKey = Buffer.from(config.symmetricKey, "hex")
    const server = http.createServer(async (req, resp) => {
        try {
            logger(`URL: ${req.url} METHOD ${req.method}`)
            if (!req.url) {
                logger("URL is required")
                resp.writeHead(202)
                resp.end()
                return
            }
            if (req.url.length > 100) {
                logger("URL is too long")
                resp.writeHead(202)
                resp.end()
                return
            }
            if (req.url == "/end") { // if it was end of stream willed by client
                logger("URL end")
                const connectionID = req.headers["cd"] as string
                if (!connectionID) {
                    resp.writeHead(202)
                    resp.end()
                    return
                }
                if (!sockets.has(connectionID)) {
                    resp.writeHead(202)
                    resp.end()
                    return
                }
                sockets.get(connectionID)?.socket?.end()
                sockets.delete(connectionID)
                resp.writeHead(202)
                resp.end()
                return
            } else if (req.url == "/inform") {
                logger("URL contains inform")
                const informRequest: Buffer[] = []
                req.on('data', async (bod: Buffer) => {
                    informRequest.push(bod)
                })
                await new Promise((resolve, reject) => {
                    req.on('end', async () => {
                        resolve(reject)
                    })
                })
                const bod = Buffer.concat(informRequest)
                logger("We should get a data here")
                logger("Data Encrypted:\n" + bod.toString("utf8"))
                const extractIv = bod.subarray(0, 12)
                const tag = bod.subarray(12, 28)
                const encryptedChunk = bod.subarray(28)
                const decipher = crypto.createDecipheriv("aes-256-gcm", symmetricKey, extractIv)
                decipher.setAuthTag(tag)
                const decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                logger("Data Decrypted:\n" + decryptedChunk.toString('utf8'))
                const things = decryptedChunk.toString('utf8').split(',')!
                const dstaddr = things[0]!
                const dstport = parseInt(things[1]!)
                const connectionID = things[2]!
                const atyp = things[3]!
                const yesOrNot = await new Promise<boolean>((resolve) => {
                    resolve(sockets.has(connectionID))
                })
                if (!yesOrNot) {
                    let fastestWorkingIP: string | undefined
                    if (atyp === "3")
                        fastestWorkingIP = await getFastestIP(dstaddr, dstport)
                    else
                        fastestWorkingIP = dstaddr
                    if (!fastestWorkingIP) {
                        const iv = crypto.randomBytes(12)
                        const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                        const encryptedMsg = Buffer.concat([cipher.update(Buffer.from("end")), cipher.final()])
                        const tag = cipher.getAuthTag()
                        resp.writeHead(202)
                        resp.end(Buffer.concat([iv, tag, encryptedMsg]))
                        sockets.delete(connectionID)
                        return
                    }
                    const appServer = net.createConnection(dstport, fastestWorkingIP)
                    appServer.on('end', async () => {
                        logger("This happened way before so we fuck ass bitch")
                        sockets.delete(connectionID)
                    })

                    sockets.set(connectionID, { socket: appServer, bandwidth: 512 * 1024 })
                    const res = await new Promise<Boolean>((resolve) => {
                        const connectionTimeout = setTimeout(() => {
                            if (appServer)
                                appServer.destroy()
                            resolve(false)
                        }, 25000)
                        appServer.once('connect', async () => {
                            clearTimeout(connectionTimeout)
                            resolve(true)
                        })
                        appServer.once('error', () => {
                            clearTimeout(connectionTimeout)
                            if (appServer)
                                appServer.destroy()
                            resolve(false)
                        })
                    })
                    if (!res) {
                        resp.writeHead(202)
                        resp.end()
                        sockets.delete(connectionID)
                        return
                    }

                    resp.writeHead(202)
                    resp.end()
                    logger("I wrote for inform")
                    return
                }
            } else if (req.url == "/dc") { // real request, /dc
                logger("BUT I GET THERE RIGHT ???")
                const m = req.method  // read or write?
                const connectionID = req.headers["cd"] as string
                const bandwidth = req.headers["bd"] as string
                if (!connectionID || !bandwidth) {
                    resp.writeHead(202)
                    resp.end()
                    return
                }
                const yesOrNot = await new Promise<boolean>((resolve) => {
                    resolve(sockets.has(connectionID))
                })

                if (!yesOrNot) {
                    logger("I write")
                    resp.writeHead(203)
                    resp.end()
                    return
                }
                sockets.set(connectionID, { socket: sockets.get(connectionID)!.socket, bandwidth: parseInt(bandwidth) })

                logger("The method is " + m)
                if (m == 'POST') { // r
                    logger("POST")
                    let reqBuff: Buffer[] = []
                    let llength = 0
                    req.on('data', (data: Buffer) => {
                        llength += data.length
                        if (llength > (1024 * 1024 * 10)) {
                            reqBuff = []
                            req.removeAllListeners()
                            return
                        }
                        reqBuff.push(data)
                    })
                    req.on('end', () => {
                        const sag = Buffer.concat(reqBuff)
                        const extractIv = sag.subarray(0, 12)
                        const tag = sag.subarray(12, 28)
                        const encryptedChunk = sag.subarray(28)
                        const decipher = crypto.createDecipheriv("aes-256-gcm", symmetricKey, extractIv)
                        decipher.setAuthTag(tag)
                        let decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                        sockets.get(connectionID)!.socket!.write(decryptedChunk)
                    })
                    resp.writeHead(202)
                    resp.end()
                    return
                } else if (m == 'GET') { // w
                    logger("Shito")
                    let buffass: Buffer[] = []
                    let timeout: NodeJS.Timeout | null = null
                    let length = 0
                    let finished = new AbortController()
                    const pqueue = new PQueue({ concurrency: 1 })
                    logger("I get there right?")
                    while (!finished.signal.aborted) {
                        const sock = await new Promise<{
                            socket: net.Socket | undefined
                            bandwidth?: number
                        } | null>((resolve) => {
                            try {
                                resolve(sockets.get(connectionID)!)
                            } catch (e) {
                                resolve(null)
                            }
                        })
                        const data = await readBlocking(sock?.socket!, 100, buffass, pqueue, length, finished)
                        if (data === null) {
                            if (sock?.socket?.destroyed)
                                finished.abort()
                        } else {
                            length += data.length
                            logger("The length: " + length)
                            buffass.push(data)
                        }
                        if (timeout) {
                            logger("Timeout clear")
                            clearTimeout(timeout)
                        }

                        const bandwidth = sock!.bandwidth!
                        if (length > bandwidth) {
                            logger("we should push right now")
                            pqueue.add(async () => {
                                finished.abort()
                            })
                        }

                    }
                    // well if the socket was still open we let it be open?
                    logger("Here comes reall tunneling")
                    let msg = Buffer.concat(buffass)
                    const iv = crypto.randomBytes(12)
                    const cipher = crypto.createCipheriv("aes-256-gcm", symmetricKey, iv)
                    const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                    const tag = cipher.getAuthTag()
                    resp.writeHead(202)
                    resp.end(Buffer.concat([iv, tag, encryptedMsg]))
                }
            }
        } catch (e) {
            logger("Fuck ass error " + e)
            resp.writeHead(202)
            resp.end()
            req.removeAllListeners()
        }
    })
    server.listen(8000, "0.0.0.0", () => {
        logger("Listening on 8000", "info")
    })
} else {
    const sclient = new S3Light({
        endPoint: config.endpointUrl,
        region: config.zone,
        accessKey: config.accessKey,
        bucket: config.bucket,
        pathStyle: config.pathstyle,
        secretKey: config.secretKey
    })

    const justForDelete = new S3Client({
        region: config.zone,
        endpoint: config.endpointUrl,
        credentials: {
            accessKeyId: config.accessKey,
            secretAccessKey: config.secretKey,
        },
        requestHandler: {
            httpsAgent: new https.Agent({
                keepAlive: true,
                keepAliveMsecs: 30_000,
                timeout: 60_000,
                maxSockets: config.concurrency
            }),
            connectionTimeout: 60_000,
            socketTimeout: 60_000
        },
        retryMode: 'adaptive',
        maxAttempts: 8,
        forcePathStyle: config.pathstyle
    })

    const s3 = new S3Client({
        region: config.zone,
        endpoint: config.endpointUrl,
        credentials: {
            accessKeyId: config.accessKey,
            secretAccessKey: config.secretKey,
        },
        requestHandler: {
            httpsAgent: new https.Agent({
                keepAlive: true,
                keepAliveMsecs: 30_000,
                timeout: 60_000,
                maxSockets: config.concurrency
            }),
            connectionTimeout: 60_000,
            socketTimeout: 60_000
        },
        retryMode: 'adaptive',
        maxAttempts: 8,
        forcePathStyle: config.pathstyle
    })

    const s32 = new S3Client({
        region: config.zone,
        endpoint: config.endpointUrl,
        credentials: {
            accessKeyId: config.accessKey,
            secretAccessKey: config.secretKey,
        },
        requestHandler: {
            httpsAgent: new https.Agent({
                keepAlive: true,
                keepAliveMsecs: 30_000,
                maxSockets: config.concurrency,
                timeout: 60_000,
            }),
            connectionTimeout: 60_000,
            socketTimeout: 60_000
        },
        retryMode: 'adaptive',
        maxAttempts: 8,
        forcePathStyle: config.pathstyle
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
                            if (!ls.length) {
                                logger(`Nothing to delete`, "info")
                                return
                            } else
                                logger(`Letsadw collect some garbage`, "info")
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
                            if (!ls.Contents?.length) {
                                logger(`Nothing to delete`, "info")
                                return
                            } else {
                                logger("Lets delete", "info")
                            }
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
                            } catch (e) {
                                logger("Failed to delete with DeleteObjectsCommand", "info")
                                logger(e as any)
                            }
                            await Promise.all(ls.Contents.map((async (_objectUUID) => {
                                logger(`In promise ${_objectUUID.Key} and apps`)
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
                                    logger(`heeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeey ${proxyBandContents?.length}, ${proxyBandContents}`)
                                    if (proxyBandContents && proxyBandContents.length > 0)
                                        if (!config.deleteManual) {
                                            logger("Deleting all these shits")
                                            //console.log(proxyBandContents)
                                            await justForDelete.send(
                                                new DeleteObjectsCommand({
                                                    Bucket: bucketName,
                                                    Delete: {
                                                        Objects: proxyBandContents
                                                    },
                                                })
                                            )
                                            logger("Delete done")
                                        }
                                        else
                                            await Promise.all(proxyBandContents.map(async (key) => {
                                                await justForDelete.send(new DeleteObjectCommand({
                                                    Bucket: bucketName,
                                                    Key: key.Key
                                                }))
                                            }))
                                    logger(`app ${appServerContents?.length} ${appServerContents}`)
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
                                    logger(`proxy ${proxyContents?.length} ${proxyContents}`)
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

                                } catch (e) {
                                    logger("Failed to delete with DeleteObjectsCommand", "info")
                                    logger(e as any)
                                }
                            })))
                        }))
                    }
                } catch (e) {
                    logger(`failed to delete ${e}`, "error")
                }
            })
        }, 2000)
    }

    const bucketName = config.bucket

    let conn: Redis | null
    if (mode == 'redis') {
        if (config.tls == "")
            conn = new Redis(config.connstring, {
                maxRetriesPerRequest: null,
                keepAlive: 10000
            })
        else
            conn = new Redis(config.connstring, {
                maxRetriesPerRequest: null,
                keepAlive: 10000,
                tls: { servername: config.tls }
            })
    }
    if (mode != "s3" && config.pingAllT)
        try {
            await conn!.ping()
        } catch (e) {
        }

    function keyReady(s: any): Promise<void> {
        if (s.ready) return Promise.resolve()
        return new Promise<void>((r) => s.waiters.push(r))
    }
    function signalKeyReady(s: any): void {
        s.ready = true
        for (const w of s.waiters.splice(0)) w()
    }
    function resetKeyReady(s: any): void {
        s.ready = false
    }

    // The use of pkey and privkey should be atomic? well that might suck? well sockets list is sync too
    // So it dosent suck, so I consider the usage of privKey and pKey atomic and there shouldnt be any issue 
    /*
        We should have a listener that should reset every 5minute
        in this listener we should accept all clients safely with hmac verification
        each client has its own hmac sha256
    */

    const mapOfKeys: Map<string, {
        key?: crypto.KeyPairExportResult<{}>,
        serverPrivateKey?: crypto.KeyObject,
        serverPublicKey?: crypto.KeyObject,
        serverPrivateKeyOld?: crypto.KeyObject,
        serverPublicKeyOld?: crypto.KeyObject,
        clientPublicKey?: crypto.KeyObject,
        clientPublicKeyOld?: crypto.KeyObject,
        symmetricKey?: Buffer,
        oldSymmetricKey?: Buffer
        symmetricKeyQueue?: PQueue
        ready?: boolean,
        waiters?: Array<() => void>,
        tim?: number,
        timOld?: number
        success?: boolean,
        hmac?: Buffer,
        hmacOld?: Buffer,
        sockets?: Map<string, { socket: Socket | undefined, bandwidth?: number, assumedClientIv?: bigint }>,
        seenInforms?: Map<string, any> // might be absurd but i do this to make map collide leaser
    }> = new Map()
    for (let i = 0; i < config.prefixes.length; i++)
        mapOfKeys.set(config.prefixes[i]!, {
            ready: false,
            tim: Date.now(),
            success: false,
            key: crypto.generateKeyPairSync('x25519'),
            waiters: [],
            sockets: new Map<string, { socket: Socket | undefined, bandwidth?: number, assumedClientIv?: bigint }>(),
            seenInforms: new Map<string, any>,
            symmetricKeyQueue: new PQueue({ concurrency: 1 })
        })

    for (let i = 0; i < config.prefixes.length; i++) {
        setImmediate(async () => {
            while (true) {
                const get = mapOfKeys.get(config.prefixes[i]!)!
                if ((Date.now() - get.tim!) > 300000) {
                    get.success = true
                    get.tim = Date.now()
                    get.timOld = get.tim!
                    mapOfKeys.set(config.prefixes[i]!, get)
                }
                //if (get.timOld && (Date.now() - get.timOld) > 600000)
                //    get.seenInforms?.clear()
                if (get.serverPrivateKey && get.serverPublicKey && get.success) {
                    get.serverPrivateKeyOld = get.key!.privateKey
                    get.serverPublicKeyOld = get.key!.publicKey
                    get.clientPublicKeyOld = get.clientPublicKey!
                    get.oldSymmetricKey = get.symmetricKey!
                    get.hmacOld = get.hmac!
                    get.key = crypto.generateKeyPairSync('x25519')
                }
                get.serverPrivateKey = get.key!.privateKey
                get.serverPublicKey = get.key!.publicKey
                const serverPublicKeySend = Buffer.from(get.serverPublicKey.export({ format: 'jwk' }).x!, 'base64url')
                const hmac = crypto.createHmac("sha256", Buffer.from(config.hmacSHA256s[i]!, 'base64')).update(serverPublicKeySend).digest()
                get.hmac = hmac
                mapOfKeys.set(config.prefixes[i]!, get)
                try {
                    if (mode == "redis") {
                        let conn1: Redis
                        if (config.tls == "")
                            conn1 = new Redis(config.connstring, {
                                maxRetriesPerRequest: null,
                                keepAlive: 10000
                            })
                        else
                            conn1 = new Redis(config.connstring, {
                                maxRetriesPerRequest: null,
                                keepAlive: 10000,
                                tls: { servername: config.tls }
                            })
                        logger("asb")
                        try {
                            await conn!.del(`pkey/${config.prefixes[i]}`)
                            conn1!.lpush(`pkey/${config.prefixes[i]}`, serverPublicKeySend)
                            logger("IM WAIIIIIIIIIIITING")
                            const clientHmacAndPub = await conn1!.brpopBuffer(`hmacPkey/${config.prefixes[i]}`, 1)
                            if (!clientHmacAndPub) {
                                get.success = false
                                logger("Continuing ", "info")
                                continue
                            }
                            const clientData = Buffer.from(clientHmacAndPub?.[1]!)
                            if (!clientData || clientData.length !== 64) {
                                get.success = false
                                logger("Continuing " + clientData?.length, "error")
                                continue
                            }
                            if (!crypto.timingSafeEqual(clientData.subarray(0, 32), hmac)) {
                                get.success = false
                                logger("WE ARE UNDER ATTACK, SOMEBODY HAS HAND ON CONNECTION, CHECK REDIS", "error")
                                continue
                            }
                            resetKeyReady(get)
                            get.clientPublicKey = crypto.createPublicKey({
                                key: { kty: 'OKP', crv: 'X25519', x: Buffer.from(clientData).subarray(32).toString('base64url') },
                                format: 'jwk',
                            })
                            await get.symmetricKeyQueue!.add(() => get.symmetricKey = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                                publicKey: get.clientPublicKey!, privateKey: get.serverPrivateKey!
                            }), Buffer.from(config.hmacSHA256s[i]!, 'base64'), hmac, 32)))
                            logger("I approved")
                            get.success = false
                            mapOfKeys.set(config.prefixes[i]!, get)
                            signalKeyReady(get)
                        } finally {
                            conn1.disconnect()
                        }
                        logger("khar")
                    } else if (mode == "s3") {
                        let retryNow = false
                        try {
                                if (config.minimalClient)
                                    await sclient.putObject(`answer/${config.prefixes[i]}`, Buffer.from([0x01]))
                                else
                                    await s3.send(new PutObjectCommand({
                                        Bucket: bucketName, Key: `answer/${config.prefixes[i]}`,
                                        ACL: 'private', Body: Buffer.from([0x01]),
                                    }))

                                if (config.minimalClient) {
                                    await Promise.all([
                                        sclient.deleteObject(`pkey/${config.prefixes[i]}`).catch(() => { }),
                                        sclient.deleteObject(`hmacPkey/${config.prefixes[i]}`).catch(() => { }),
                                    ])
                                } else {
                                    await Promise.all([
                                        s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: `pkey/${config.prefixes[i]}` })).catch(() => { }),
                                        s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: `hmacPkey/${config.prefixes[i]}` })).catch(() => { }),
                                    ])
                                }

                                if (config.minimalClient)
                                    await sclient.putObject(`pkey/${config.prefixes[i]}`, serverPublicKeySend as Uint8Array<ArrayBuffer>)
                                else
                                    await s3.send(new PutObjectCommand({
                                        Bucket: bucketName, Key: `pkey/${config.prefixes[i]}`,
                                        ACL: 'private', Body: serverPublicKeySend,
                                    }))

                            let clientHmacAndPub: Buffer | null = null
                            const waitStart = Date.now()
                            while (Date.now() - waitStart < 30000) {
                                try {
                                    if (config.minimalClient) {
                                        const data = await sclient.getObject(`hmacPkey/${config.prefixes[i]}`)
                                        clientHmacAndPub = Buffer.from(await data.arrayBuffer())
                                    } else {
                                        const data = await s3.send(new GetObjectCommand({ Bucket: bucketName, Key: `hmacPkey/${config.prefixes[i]}` }))
                                        clientHmacAndPub = Buffer.from(await data.Body!.transformToByteArray())
                                    }
                                    break
                                } catch {
                                    await new Promise(r => setTimeout(r, 500))
                                }
                            }

                            if (!clientHmacAndPub) {
                                get.success = false
                                logger("Timeout waiting for hmacPkey", "info")
                                continue
                            }
                            if (clientHmacAndPub.length !== 64) {
                                get.success = false
                                logger("Bad hmacPkey length: " + clientHmacAndPub.length, "error")
                                try {
                                    if (config.minimalClient) await sclient.deleteObject(`hmacPkey/${config.prefixes[i]}`)
                                    else await s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: `hmacPkey/${config.prefixes[i]}` }))
                                } catch { }
                                continue
                            }
                            if (!crypto.timingSafeEqual(clientHmacAndPub.subarray(0, 32), hmac)) {
                                get.success = false
                                logger("Mismatch, signaling client to retry", "info")
                                try {
                                    if (config.minimalClient)
                                        await sclient.putObject(`answer/${config.prefixes[i]}`, Buffer.from([0x01]))
                                    else
                                        await s3.send(new PutObjectCommand({
                                            Bucket: bucketName, Key: `answer/${config.prefixes[i]}`,
                                            ACL: 'private', Body: Buffer.from([0x01]),
                                        }))
                                } catch { }
                                try {
                                    if (config.minimalClient) await sclient.deleteObject(`hmacPkey/${config.prefixes[i]}`)
                                    else await s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: `hmacPkey/${config.prefixes[i]}` }))
                                } catch { }
                                retryNow = true
                                break
                            }

                            resetKeyReady(get)
                            get.clientPublicKey = crypto.createPublicKey({
                                key: { kty: 'OKP', crv: 'X25519', x: clientHmacAndPub.subarray(32).toString('base64url') },
                                format: 'jwk',
                            })
                            await get.symmetricKeyQueue!.add(() => get.symmetricKey = Buffer.from(crypto.hkdfSync('sha256',
                                crypto.diffieHellman({
                                    publicKey: get.clientPublicKey!, privateKey: get.serverPrivateKey!,
                                }), Buffer.from(config.hmacSHA256s[i]!, 'base64'), hmac, 32)))
                            mapOfKeys.set(config.prefixes[i]!, get)
                            logger("APPROVED")

                            try {
                                if (config.minimalClient)
                                    await sclient.putObject(`answer/${config.prefixes[i]}`, Buffer.from([0x00]))
                                else
                                    await s3.send(new PutObjectCommand({
                                        Bucket: bucketName, Key: `answer/${config.prefixes[i]}`,
                                        ACL: 'private', Body: Buffer.from([0x00]),
                                    }))
                            } catch { }

                            try {
                                if (config.minimalClient) {
                                    await Promise.all([
                                        sclient.deleteObject(`pkey/${config.prefixes[i]}`).catch(() => { }),
                                        sclient.deleteObject(`hmacPkey/${config.prefixes[i]}`).catch(() => { }),
                                    ])
                                } else {
                                    await Promise.all([
                                        s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: `pkey/${config.prefixes[i]}` })).catch(() => { }),
                                        s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: `hmacPkey/${config.prefixes[i]}` })).catch(() => { }),
                                    ])
                                }
                            } catch { }

                            signalKeyReady(get)
                        } catch (e) {
                            await new Promise<void>((resolve) => setTimeout(resolve, 1000))
                            continue
                        }

                        if (retryNow) {
                            retryNow = false
                            await new Promise(r => setTimeout(r, 1000))
                            continue
                        }
                    }
                } catch (e) {
                    await new Promise<void>((resolve) => setTimeout(resolve, 1000))
                    continue
                }
            }
        })
    }

    async function popperBuffer2(key: string, prefix: string, connectionID: string, ctl: AbortController) {
        let delay = 10
        for (let i = 0; i < 200; i++) {
            try {
                logger("Again here")
                if (ctl.signal.aborted) {
                    logger("Freeing memory")
                    if (mapOfKeys.get(key)?.sockets?.has(connectionID))
                        mapOfKeys.get(key)?.sockets?.delete(connectionID)
                    if (config.minimalClient)
                        sclient.putObject(`${prefix}/dead/${connectionID}`, "0")
                    else
                        s3.send(new PutObjectCommand({
                            Bucket: bucketName,
                            Key: `${prefix}/dead/${connectionID}`,
                            ACL: 'private',
                            Body: "0",
                        }))
                    return undefined
                }
                logger("he?")
                let bod: Buffer
                if (config.minimalClient) {
                    const data = await sclient.getObject(`${key}`)
                    bod = Buffer.from(new Uint8Array(await data.arrayBuffer()))
                } else {
                    const data = await s3.send(new GetObjectCommand({ Bucket: bucketName, Key: `${key}` }))
                    bod = Buffer.from(await data.Body!.transformToByteArray())
                }
                return bod
            } catch (e) {
                logger("waiting shit")
                await new Promise(r => setTimeout(r, delay))
                delay = Math.min(delay ** 2, 500)
            }
        }
    }

    const prefixIndex = (p: string) => config.prefixes.indexOf(p)
    const secretFor = (p: string) => Buffer.from(config.hmacSHA256s[prefixIndex(p)]!, 'base64')
    const callback = (payload: Uint8Array<ArrayBufferLike>, prefix: string) => {
        setImmediate(async () => {
            try {
                logger("Subarjerk")
                // Its for inform this can be random
                const extractIv = payload.subarray(0, 12)
                const tag = payload.subarray(12, 28)
                const connectionID = bufferToUuid(Buffer.from(payload.subarray(28, 44)))
                await keyReady(mapOfKeys.get(prefix))
                if (mapOfKeys.get(prefix)!.seenInforms!.has(connectionID)) {
                    logger("Already exists! dropping", "error")
                    return
                }
                const encryptedChunk = payload.subarray(44)
                logger("Subarjerk after")
                let decipher: crypto.DecipherGCM
                logger("waiting")
                logger("Waiting done")
                let bbad = false
                await mapOfKeys.get(prefix)!.symmetricKeyQueue!.add(() => {
                    logger("adwdada")
                    //console.log(mapOfKeys.get(prefix)!.clientPublicKey)
                    //console.log(mapOfKeys.get(prefix)!.serverPrivateKey)
                    const compare = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                        publicKey: mapOfKeys.get(prefix)!.clientPublicKey!, privateKey: mapOfKeys.get(prefix)!.serverPrivateKey!
                    }), secretFor(prefix), mapOfKeys.get(prefix)!.hmac!, 32))
                    if (compare.equals(mapOfKeys.get(prefix)!.symmetricKey!))
                        decipher = crypto.createDecipheriv("aes-256-gcm", mapOfKeys.get(prefix)!.symmetricKey!, extractIv)
                    else
                        try {
                            const compare2 = Buffer.from(crypto.hkdfSync('sha256', crypto.diffieHellman({
                                publicKey: mapOfKeys.get(prefix)!.clientPublicKeyOld!, privateKey: mapOfKeys.get(prefix)!.serverPrivateKeyOld!
                            }), secretFor(prefix), mapOfKeys.get(prefix)!.hmacOld!, 32))
                            if (mapOfKeys.get(prefix)!.oldSymmetricKey!.equals(compare2))
                                decipher = crypto.createDecipheriv("aes-256-gcm", mapOfKeys.get(prefix)!.oldSymmetricKey!, extractIv)
                            else
                                bbad = true
                        } catch (e) {
                            bbad = true
                        }
                })
                if (bbad) {
                    logger("WE ARE UNDER ATTACK", "error")
                    return
                }
                decipher!.setAuthTag(tag)
                decipher!.setAAD(payload.subarray(28, 44), { plaintextLength: encryptedChunk.length })
                const decryptedChunk1 = Buffer.concat([decipher!.update(encryptedChunk), decipher!.final()])
                mapOfKeys.get(prefix)!.seenInforms!.set(connectionID, {})
                const things = decryptedChunk1.toString('utf8').split(',')!
                const dstaddr = things[0]!
                const dstport = parseInt(things[1]!)
                const atyp = things[2]!
                logger("HEY")
                const ourPublicKey = crypto.createPublicKey({
                    key: { kty: 'OKP', crv: 'X25519', x: things[4]! }, // serverPublicKey
                    format: 'jwk',
                })
                let clientIv = 0n
                let clientAIv = 0n
                const clientIvQueue = new PQueue({ concurrency: 1 })
                const clientAIvQueue = new PQueue({ concurrency: 1 })
                let serverIv = (0n << 96n) - 1n
                let iv: Buffer
                const serverIvQueue = new PQueue({ concurrency: 1 })
                const dh: { dh: Buffer | boolean } = { dh: Buffer.from("") }
                logger("HEY im logging")
                logger(things[4]!)
                logger(things[3]!)
                await mapOfKeys.get(prefix)!.symmetricKeyQueue!.add(() => { // If a serverPublicKey changes right the moment we drived this key, what happens?
                    if (ourPublicKey.equals(mapOfKeys.get(prefix)!.serverPublicKey!))
                        dh.dh = crypto.diffieHellman({
                            publicKey: crypto.createPublicKey({
                                key: { kty: 'OKP', crv: 'X25519', x: things[3]! }, // clientPublicKey
                                format: 'jwk',
                            }), privateKey: mapOfKeys.get(prefix)!.serverPrivateKey!
                        })
                    else if (ourPublicKey.equals(mapOfKeys.get(prefix)!.serverPublicKeyOld!)) {
                        dh.dh = crypto.diffieHellman({
                            publicKey: crypto.createPublicKey({
                                key: { kty: 'OKP', crv: 'X25519', x: things[3]! }, // clientPublicKey
                                format: 'jwk',
                            }), privateKey: mapOfKeys.get(prefix)!.serverPrivateKeyOld!
                        })
                    } else
                        dh.dh = false
                })
                if (!dh.dh)
                    return // Well we got an inform that was saying wrong publicKey so we just drop everything

                const usingSymmetricKey1 = Buffer.from(crypto.hkdfSync('sha256', dh.dh as Buffer, secretFor(prefix), `normal${connectionID}`, 32))
                const usingSymmetricKeyACK = Buffer.from(crypto.hkdfSync('sha256', dh.dh as Buffer, secretFor(prefix), `ack${connectionID}`, 32))

                logger("THE LENGTH " + usingSymmetricKey1.length)

                let blconn1: Redis | null
                if (mode != "s3") {
                    if (config.tls == "")
                        blconn1 = new Redis(config.connstring, {
                            maxRetriesPerRequest: null,
                            keepAlive: 10000
                        })
                    else
                        blconn1 = new Redis(config.connstring, {
                            maxRetriesPerRequest: null,
                            keepAlive: 10000,
                            tls: { servername: config.tls }
                        })

                }
                let ackconn: Redis | null
                if (mode != "s3") {
                    if (config.tls == "")
                        ackconn = new Redis(config.connstring, {
                            maxRetriesPerRequest: null,
                            keepAlive: 10000
                        })
                    else
                        ackconn = new Redis(config.connstring, {
                            maxRetriesPerRequest: null,
                            keepAlive: 10000,
                            tls: { servername: config.tls }
                        })

                }

                if (mode == "redis" && config.pingAllT)
                    try {
                        await blconn1!.ping()
                        await ackconn!.ping()
                    } catch (e) {
                        return
                    }

                let pinger: NodeJS.Timeout | null
                if (mode == "redis" && config.pingAllT)
                    pinger = setInterval(async () => {
                        try {
                            await blconn1!.ping()
                            await ackconn!.ping()
                        } catch (e) {
                            clearInterval(pinger!)
                            blconn1!.quit().catch(() => { })
                            ackconn!.quit().catch(() => { })
                            clearInterval(interv!)
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        }
                    }, 10000)

                let bandwidth = { dumber: 512 * 1024 }
                const bandwidthQueue = new PQueue({ concurrency: 1 })
                const interv = mode == "redis" ? setInterval(async () => {
                    let buffered: Uint8Array<ArrayBufferLike> | undefined
                    if (mode == "redis") {
                        buffered = (await ackconn!.brpopBuffer(`${prefix}/ack,${connectionID}`, 0))?.[1]
                        if (!buffered) {
                            logger("Buffered issue")
                            return
                        }
                        const extractIvACK = buffered!.subarray(0, 12) // We except clientIv start from 0
                        let bad = false
                        await clientAIvQueue.add(() => {
                            if (makeIv12Byte(clientAIv).equals(extractIvACK))
                                clientAIv += 1n
                            else
                                bad = true
                        })
                        if (bad) {
                            logger("We are under attack, ack iv dosent seem be good", "error")
                            return
                        }
                        const tagACK = buffered!.subarray(12, 28)
                        const encryptedChunkACK = buffered!.subarray(28)
                        const decipherACK = crypto.createDecipheriv("aes-256-gcm", usingSymmetricKeyACK, extractIvACK)
                        decipherACK.setAuthTag(tagACK)
                        const decryptedChunkACK = Buffer.concat([decipherACK.update(encryptedChunkACK), decipherACK.final()])
                        bandwidthQueue.add(() => bandwidth.dumber = parseInt(decryptedChunkACK.toString('utf8')))
                    }
                }, 1000) : null
                if (mode == "s3")
                    setImmediate(async () => {
                        while (!(aborti.signal.aborted)) {
                            try {
                                logger("Err?")
                                let bod: Buffer
                                if (config.minimalClient) {
                                    const data = await sclient.getObject(`${prefix}/proxyband,${connectionID}/${inSeq}`)
                                    bod = Buffer.from(await data.arrayBuffer())
                                } else {
                                    const data = await s3.send(new GetObjectCommand({ Bucket: bucketName, Key: `${prefix}/proxyband,${connectionID}/${inSeq}` }))
                                    bod = Buffer.from(await data.Body!.transformToByteArray())
                                }
                                bandwidth.dumber = parseInt(bod.toString())
                                logger("No Err?")
                                await new Promise((resolve) => setTimeout(resolve, 1000))
                            } catch (e) {
                                await new Promise((resolve) => setTimeout(resolve, 1000))
                                continue
                            }
                        }
                    })

                let inSeq = "0"
                let outSeq = "0"
                logger("This aborti")
                const aborti = new AbortController()
                logger("Again this aborti")
                while (mode == "s3" ? !(aborti.signal.aborted) : true) {
                    let request: Buffer | undefined
                    if (mode != "s3") {
                        request = (await blconn1!.brpopBuffer(`${prefix}/proxy,${connectionID}/${inSeq}`, 0))?.[1]
                    } else {
                        logger(`${prefix}/proxy,${connectionID}/${inSeq}`)
                        request = await popperBuffer2(`${prefix}/proxy,${connectionID}/${inSeq}`, prefix, connectionID, aborti)
                    }
                    logger("IS this because of that proxy, shit?")
                    if (!request) {
                        logger("Request issue")
                        mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket?.end()
                        mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                        mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        if (mode == "redis") {
                            clearInterval(pinger!)
                            await blconn1!.del(`${prefix}/appserver,${connectionID}`)
                            blconn1!.quit().catch(() => { })
                            ackconn!.quit().catch(() => { })
                            clearInterval(interv!)
                        }
                        aborti.abort()
                        break
                    }
                    logger("After match, the version being used " + inSeq)
                    const extractIv = request!.subarray(0, 12)
                    let bad = false
                    await clientIvQueue.add(() => {
                        logger(`makeIv: ${makeIv12Byte(clientIv).toString('hex')}\nextractIv: ${extractIv.toString('hex')}`)
                        if (makeIv12Byte(clientIv).equals(extractIv))
                            clientIv += 1n
                        else
                            bad = true
                    })
                    if (bad) {
                        logger("We are under attack, iv dosent seem be good", "error")
                        return
                    }
                    const tag = request!.subarray(12, 28)
                    const encryptedChunk = request!.subarray(28)
                    const decipher = crypto.createDecipheriv("aes-256-gcm", usingSymmetricKey1, extractIv)
                    decipher.setAuthTag(tag)
                    const decryptedChunk = Buffer.concat([decipher.update(encryptedChunk), decipher.final()])
                    logger("The version now we want after " + inSeq)
                    if (!Buffer.from('end', 'binary').compare(decryptedChunk)) {
                        logger("Freeing memory from client")
                        mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket?.end()
                        mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                        mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        aborti.abort()
                        if (mode == "redis") {
                            clearInterval(interv!)
                            clearInterval(pinger!)
                            blconn1!.quit().catch(() => { })
                            ackconn!.quit().catch(() => { })
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                        }
                        break
                    }
                    const newVersion = decryptedChunk.subarray(0, 10)
                    inSeq = newVersion.toString('hex')
                    const realMsg = decryptedChunk.subarray(10)
                    if (!mapOfKeys.get(prefix)!.sockets!.has(connectionID)) {
                        let fastestWorkingIP: string | undefined
                        if (atyp === "3")
                            fastestWorkingIP = await getFastestIP(dstaddr, dstport)
                        else
                            fastestWorkingIP = dstaddr
                        if (!fastestWorkingIP) {
                            let msg = Buffer.from('end', 'binary')
                            let ivCopy: Buffer
                            await serverIvQueue.add(() => {
                                iv = makeIv12Byte(serverIv--)
                                ivCopy = iv
                            })
                            const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                            const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                            const tag = cipher.getAuthTag()
                            if (mode != "s3") {
                                logger("This shit")
                                await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                logger("Got fucking done")
                            } else {
                                logger("Ok before of this portion!")
                                try {
                                    if (config.minimalClient) {
                                        await sclient.putObject(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                    } else {
                                        await s3.send(new PutObjectCommand({
                                            Bucket: bucketName,
                                            Key: `${prefix}/appserver,${connectionID}/${outSeq}`,
                                            ACL: 'private',
                                            Body: Buffer.concat([ivCopy!, tag, encryptedMsg]),
                                        }))
                                    }
                                    logger("The version is now " + outSeq)
                                } catch (reason) {
                                    logger(`Problem with pushing appserver end ${reason}`, "error")
                                }
                            }
                            if (mode == "redis") {
                                clearInterval(interv!)
                                clearInterval(pinger!)
                                blconn1!.quit().catch(() => { })
                                ackconn!.quit().catch(() => { })
                            }
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                            break
                        }
                        logger('Hexi serverIv: ' + makeIv12Byte(serverIv).toString('hex'))
                        const appServer = net.createConnection(dstport, fastestWorkingIP)
                        appServer.on('end', () => {
                            logger("Server aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaborti")
                            aborti.abort()
                            if (mode == "redis") {
                                clearInterval(interv!)
                                clearInterval(pinger!)
                                blconn1!.quit().catch(() => { })
                                ackconn!.quit().catch(() => { })
                                mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                                mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                            }
                        })
                        appServer.setTimeout(60000)
                        appServer.on('timeout', () => {
                            aborti.abort()
                            if (mode == "redis") {
                                clearInterval(interv!)
                                clearInterval(pinger!)
                                blconn1!.quit().catch(() => { })
                                ackconn!.quit().catch(() => { })
                                mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                                mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                            }
                        })

                        mapOfKeys.get(prefix)!.sockets!.set(connectionID, { socket: appServer })
                        const res = await new Promise<Boolean>((resolve) => {
                            const connectionTimeout = setTimeout(() => {
                                if (appServer)
                                    appServer.destroy()
                                resolve(false)
                            }, 25000)
                            appServer.once('connect', async () => {
                                clearTimeout(connectionTimeout)
                                resolve(true)
                            })
                            appServer.once('error', () => {
                                clearTimeout(connectionTimeout)
                                if (appServer)
                                    appServer.destroy()
                                resolve(false)
                            })
                        })
                        if (!res) {
                            mapOfKeys.get(prefix)!.sockets!.delete(connectionID)
                            mapOfKeys.get(prefix)!.seenInforms!.delete(connectionID)
                            if (mode == "redis") {
                                clearInterval(interv!)
                                clearInterval(pinger!)
                                blconn1!.quit().catch(() => { })
                                ackconn!.quit().catch(() => { })
                            }
                            break
                        }

                        mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket?.write(realMsg!)

                        let buffass: Buffer[] = []
                        let timeout: NodeJS.Timeout
                        let pqueue = new PQueue({ concurrency: 1 })
                        let length = 0
                        appServer.on('data', (data: Buffer) => {
                            logger("data arrived")
                            pqueue.add(() => {
                                logger("We are in the queue")
                                if (timeout)
                                    clearTimeout(timeout)
                                length += data.length
                                buffass.push(data)
                                pqueue.add(async () => {
                                    if (length > bandwidth.dumber) { // bigger than 2mb
                                        let msg: Buffer<ArrayBuffer> | null
                                        const concatious = Buffer.concat(buffass)
                                        const preMsg = Buffer.alloc(10 + concatious.length)
                                        const jerk = crypto.randomBytes(10)
                                        const newVersion: Buffer = jerk
                                        jerk.copy(preMsg, 0, 0, 10)
                                        concatious.copy(preMsg, 10, 0)
                                        msg = preMsg
                                        let ivCopy: Buffer
                                        await serverIvQueue.add(() => {
                                            iv = makeIv12Byte(serverIv--)
                                            ivCopy = iv
                                        })
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        if (mode != "s3") {
                                            logger("YOU MEAN IM PUSHING TO THIS ASSHOLE????")
                                            await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                        } else {
                                            try {
                                                if (config.minimalClient) {
                                                    await sclient.putObject(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                                } else {
                                                    await s3.send(new PutObjectCommand({
                                                        Bucket: bucketName,
                                                        Key: `${prefix}/appserver,${connectionID}/${outSeq}`,
                                                        ACL: 'private',
                                                        Body: Buffer.concat([ivCopy!, tag, encryptedMsg]),
                                                    }))
                                                }
                                            } catch (reason) {
                                                logger(`Problem with pushing appserver batch ${reason}`, "error")
                                            }
                                        }
                                        outSeq = newVersion!.toString('hex')
                                        logger("And it passed?")
                                        buffass = []
                                        length = 0
                                    }
                                })
                                timeout = setTimeout(() => {
                                    if (!length)
                                        return
                                    pqueue.add(async () => {
                                        let msg: Buffer<ArrayBuffer> | null
                                        const concatious = Buffer.concat(buffass)
                                        const preMsg = Buffer.alloc(10 + concatious.length)
                                        const jerk = crypto.randomBytes(10)
                                        const newVersion = jerk
                                        jerk.copy(preMsg, 0, 0, 10)
                                        concatious.copy(preMsg, 10, 0)
                                        msg = preMsg
                                        let ivCopy: Buffer
                                        await serverIvQueue.add(() => {
                                            iv = makeIv12Byte(serverIv--)
                                            ivCopy = iv
                                        })
                                        const cipher = crypto.createCipheriv("aes-256-gcm", usingSymmetricKey1, ivCopy!)
                                        const encryptedMsg = Buffer.concat([cipher.update(msg), cipher.final()])
                                        const tag = cipher.getAuthTag()
                                        if (mode != "s3") {
                                            logger("YOU MEAN IM PUSHING TO THIS ASSHOLE?")
                                            await conn!.lpush(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                        } else {
                                            logger("Sending appserver chunk in timeout")
                                            try {
                                                if (config.minimalClient) {
                                                    await sclient.putObject(`${prefix}/appserver,${connectionID}/${outSeq}`, Buffer.concat([ivCopy!, tag, encryptedMsg]))
                                                } else {
                                                    await s3.send(new PutObjectCommand({
                                                        Bucket: bucketName,
                                                        Key: `${prefix}/appserver,${connectionID}/${outSeq}`,
                                                        ACL: 'private',
                                                        Body: Buffer.concat([ivCopy!, tag, encryptedMsg]),
                                                    }))
                                                }
                                            } catch (reason) {
                                                logger(`Problem with pushing appserver batch ${reason}`, "error")
                                            }
                                            logger("It passed so means the fucking version is now this " + outSeq)
                                        }
                                        outSeq = newVersion!.toString('hex')
                                        buffass = []
                                        length = 0
                                    })
                                }, 100)
                            })
                        })
                    } else
                        mapOfKeys.get(prefix)!.sockets!.get(connectionID)?.socket?.write(realMsg!)
                }
            } catch (e) {
                logger(e as any)
            }
        })
    }

    let usedInforms: string[] = []
    const performingQueues: PQueue<PriorityQueue, QueueAddOptions>[] = []
    for (let index = 0; index < config.prefixes.length; index++)
        performingQueues.push(new PQueue({ concurrency: config.concurrency }))
    const promisePool = new PQueue({ concurrency: 1000 })
    setImmediate(async () => {
        if (mode == "redis") {
            for (let i = 0; i < config.prefixes.length; i++) {
                setImmediate(async () => {
                    let blconn: Redis | null
                    if (config.tls == "")
                        blconn = new Redis(config.connstring, {
                            maxRetriesPerRequest: null,
                            keepAlive: 10000
                        })
                    else
                        blconn = new Redis(config.connstring, {
                            maxRetriesPerRequest: null,
                            keepAlive: 10000,
                            tls: { servername: config.tls }
                        })

                    if (config.pingAllT)
                        setInterval(async () => {
                            try {
                                await blconn.ping()
                            } catch (e) {
                            }
                        }, 10000)
                    try {
                        while (true) {
                            logger(`SOMEHOW? inform${config.prefixes[i]}`)
                            const payload = await blconn.brpopBuffer(`inform${config.prefixes[i]}`, 0)
                            logger("After sex?")
                            callback(payload?.[1]!, config.prefixes[i]!)
                        }
                    } catch (e) {
                        await new Promise(r => setTimeout(r, 500))
                        logger("Bad shit redis " + e, "error")
                    }
                })
            }
        } else {
            logger("I reach there")
            await Promise.all(config.prefixes.map(async (prefix) => {
                while (true) {
                    try {
                        if (config.minimalClient) {
                            const ls = new Map((await Array.fromAsync(sclient.listObjects({ prefix: prefix + "/informs/" }), (entry) => entry.key)).map(k => [k, null]))

                            if (!ls.size) {
                                await new Promise(r => setTimeout(r, 500))
                                continue
                            }

                            const newLs = ls
                            const containList: string[] = []
                            for (const [element] of newLs) {
                                if (usedInforms.includes(element)) {
                                    containList.push(element)
                                    ls.delete(element)
                                }
                            }
                            promisePool.add(async () => {
                                logger("Deleting someshitaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                                await Promise.all(containList.map(async (key) => {
                                    await sclient.deleteObject(key)
                                }))
                                logger("Deleeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeted?")
                            })
                            performingQueues[config.prefixes.indexOf(prefix)]!.add(async () => {
                                await Promise.all(ls.entries().map(async ([key]) => {
                                    try {
                                        logger("OK HERE!" + key)
                                        const daljerk = await sclient.getObject(key)
                                        logger("OK so now this means we really have the shit out of it")
                                        callback(new Uint8Array(await daljerk.arrayBuffer()), prefix)
                                    } catch (e) {
                                        logger("Bad batch " + e)
                                    }
                                })).catch((e) => {
                                    logger("Problem in inner loop " + e, "error")
                                })
                            }).catch((e) => {
                                logger("Problem in loop " + e, "error")
                            })
                            for (const [inform] of ls)
                                usedInforms.push(inform)

                            if (usedInforms.length >= 10000) {
                                logger("Im deeeeeeeeeeeeeeeeeeeeeeeleeeeeeeeeeeeeetinggggggggggggggggg")
                                usedInforms = []
                            }

                        } else {
                            const data = await s32.send(new ListObjectsV2Command({
                                Bucket: bucketName,
                                Prefix: prefix + "/informs/",
                            }))

                            if (!data.Contents || !data.Contents.length) {
                                await new Promise(r => setTimeout(r, 500))
                                continue
                            }
                            let sagjerk = new Map(data.Contents!.map((each) => each.Key!).map(k => [k, null]))

                            const newLs = sagjerk
                            const containList: string[] = []
                            for (const [element] of newLs) {
                                if (usedInforms.includes(element)) {
                                    containList.push(element)
                                    sagjerk.delete(element)
                                }
                            }
                            promisePool.add(async () => {
                                logger("OOOOOOOOOOOOOOOK I WANNNNNNNNNNAAAAA DELETE " + containList.length)
                                if (!config.deleteManual) {
                                    try {
                                        await justForDelete.send(
                                            new DeleteObjectsCommand({
                                                Bucket: bucketName,
                                                Delete: {
                                                    Objects: containList.map(Key => ({ Key })),
                                                },
                                            })
                                        )
                                    } catch (e) {
                                        logger("Failed to delete with DeleteObjectsCommand trying with DeleteObject", "info")
                                        try {
                                            await Promise.all(containList.map(async (key) => {
                                                await justForDelete.send(new DeleteObjectCommand({
                                                    Bucket: bucketName,
                                                    Key: key
                                                }))
                                            }))
                                        } catch (e) {
                                            logger("Ok this failed too? why?")
                                            logger(e as any)
                                        }
                                    }
                                } else {
                                    try {
                                        await Promise.all(containList.map(async (key) => {
                                            await justForDelete.send(new DeleteObjectCommand({
                                                Bucket: bucketName,
                                                Key: key
                                            }))
                                        }))
                                    } catch (e) {
                                        logger("Ok this failed too? why?")
                                        logger(e as any)
                                    }
                                }
                                logger("FINIIIIIIIIIISHED?")
                            })

                            try {
                                performingQueues[config.prefixes.indexOf(prefix)]!.add(async () => {
                                    logger("OOOOOOOOOOOOOOOK I WANNNNNNNNNNAAAAA DELETE " + containList.length)
                                    await Promise.all(sagjerk.entries().map(async ([key]) => {
                                        try {
                                            logger("OK HERE! " + key)
                                            const daljerk = await s32.send(new GetObjectCommand({
                                                Bucket: bucketName, Key: key
                                            }))
                                            logger("OK so now this means we really have the shit out of it")
                                            callback(await daljerk.Body!.transformToByteArray(), prefix)
                                        } catch (e) {
                                            logger("Bad batch " + e)
                                        }
                                    })).catch((e) => {
                                        logger("Problem in inner loop " + e, "error")
                                    })
                                }).catch((e) => {
                                    logger("Problem in loop " + e, "error")
                                })
                            } catch (e) {
                                await new Promise(r => setTimeout(r, 500))
                                logger("Bad delete " + e)
                            }

                            for (const [inform] of sagjerk)
                                usedInforms.push(inform)

                            if (usedInforms.length >= 10000) {
                                logger("Im deeeeeeeeeeeeeeeeeeeeeeeleeeeeeeeeeeeeetinggggggggggggggggg")
                                usedInforms = []
                            }
                        }
                    } catch (e) {
                        await new Promise(r => setTimeout(r, 500))
                        logger("Bad shit s3 " + e, "error")
                    }
                }
            }))
        }
    })

    if (mode != "s3" && config.pingAllT)
        setInterval(async () => {
            try {
                await conn!.ping()
            } catch (e) {
            }
        }, 10000)

    process.on('uncaughtException', (error) => {
        logger(`BIG ISSUE ${error.cause}:${error.message}:${error.name}`, "error")
        logger(error as any)
    })


    const finishCallback = async () => {
        if (mode == "http")
            return
        if (conn) {
            logger("Flushing all")
            await conn.flushdb()
        }
        logger("Goodbye", "info")
        exit(0)
    }

    process.on('SIGTERM', async () => {
        await finishCallback()
    })

    process.on('SIGINT', async () => {
        await finishCallback()
    })
}
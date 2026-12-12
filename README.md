# Virtual Private Network over Redis/S3 Object Storage/CDN
This is a really simple VPN that uses Redis or AWS S3 Object storage as message bus and routes your traffic through your VPN server with it. It also have http mode, which is assumed you use a cdn for routing it.

# Features
- It uses chrome fingerprints for s3 and http modes
- Redis connection reconnect every n second

# Important
For backpressure and authentication you should use an api like this [https://github.com/Shayegan8/secap](https://github.com/Shayegan8/secap)
I didn't care about this much, so you should make backpressure yourself which can be made up with a simple number and connection closing anyway, but authentication is kinda fine

# More Important
http mode is not ready yet, its data channel were tested in old commits, maybe i remove it because its not
anything special, but other modes are really fine it has forward secrecy, replay attack protection with iv of course ivs cant collide, it has everything provider cant access anydata of yours, it just can block connections
Also in redis mode whenever you exit, it flushes out your db for NOW, i will make a logic like s3 cleanup for it

# VERY VERY Important
If somehow your hkdfSHA256 gets leaked, well its not a guessable thing but if its get leaked your connection can be hijacked easily in client side, its like tls key leak
Of course they keep it in a place to not be leaked you know? It shouldn't be rotated anyway cause it shouldn't be transmitted too, Tt shouldn't be leaked in first place, If i add an asymmetric signing/verification after it they can dos it, with authentication api even without it, no one can fuck this except people have hands on our message buses (like provider)

# How it works?
Well cdn mode is too clear its just a simple api that gives you bullshit chunk but i explain s3 and redis mode
Well the connection happens like this (not telling encryption yet)\
inform -> Telling details about connection
middle of connection
and the end
well everything should be encrypted somehow without exposing it
inform needs a symmetricKey it can have random iv, because we have a simple check that checks wether they this connectionID exists or not, so replay attack cant happen there
symmetricKey of inform gets generated like this
in start we will exchange both things, we keep doing this every five minute, its an interval
server sends its public key and client sends hmac of server public key alongside its own private key alongside the client's public key
server first validates if the hmac is fine or not (timingSafeEqual)
then we also save the client public key too
so with our private key and client public key in server and server public key and client public key in client
we can have a symmetric key that can be used for our informs
informs get encrypted with this symmetric keys and also we perform a similiar thing here for making a symmetric key for rest of our encryption, we got a symmetricKey1 for normal encryption and symmetricKeyACK (name is abritrary) for knowing how much bandwidth we should give, this is a basic forward secrecy
for replay attacks of course we use increment/decrement approach for iv, we assume serverIv is (0 << 96) - 1 and client ivs are zero, client ivs collide but both use different symmetric key
hmacSHA256 NEVER gets written in channel, its just for verification of public key we receive from client in our interval, if it becomes wrong we drop it, this is for PSK authentication, (We use hkdfSHA256 for seed of our symmetricKeys, its useful for client cause we can drop connections which have wrong public keys and those are giving us fake appserver chunks, so client connection cant be hijacked this way)

# Installation
Generate a random 32byte sha and make it base64
```
openssl rand 32 | base64
```
Put this in hmacSHA256 key in your configs in both of your server and client config.json files
```
npm install
```
```
npm run dev
```

Sample config.json that should be in current directory you run the proxy client
```
{
    "connstring": "redis url",
    "tls": "if you have tls enabled put your redis destination host here",
    "symmetricKey": "generate a 32 byte symmetric key and turn to hex",
    "mode": "s3 or redis",
    "secretKey": "if you use s3 you need your secret key",
    "accessKey": "you need access key for s3",
    "endpointUrl": "your s3 object storage url here",
    "zone": "the zone",
    "bucket": "and your bucket",
    "pathstyle": true, // Just if you want add the bucket name like a url path at the end
    "deleteManual": true, // If your endpoint dosent support DeleteObjects command you need this
    "minimalClient": true, // If you want a client dont restrict http calls and manage open sockets and etc or your provider dosent support new sdks you need this 
    "pingAllT": false, // some redis endpoints get timeout, i kept all redis connections alive however it might not help
    "prefix": "0", // this prefix should be in config of vpn server
    "hostname": "e.g cdn, your api destination",
    "logger": false,
    "delete": true,
    "hmacSHA256": "generated key explained above",
    "prefixes": [
        "0",
        "This is for deletion, in future we will have hmacSHA256s too, with a configuration wiring secap front api to this stations"
    ],
}
```

config.json sample for vpn server
```
{
    "connstring": "redis url",
    "tls": "if you have tls enabled put your redis destination host here",
    "symmetricKey": "generate a 32 byte symmetric key and turn to hex",
    "mode": "s3 or redis",
    "secretKey": "if you use s3 you need your secret key",
    "accessKey": "you need access key for s3",
    "endpointUrl": "your s3 object storage url here",
    "zone": "the zone",
    "bucket": "and your bucket",
    "pathstyle": true, // Just if you want add the bucket name like a url path at the end
    "deleteManual": true, // If your endpoint dosent support DeleteObjects command you need this
    "minimalClient": true, // If you want a client dont restrict http calls and manage open sockets and etc or your provider dosent support new sdks you need this,
    "pingAllT": false, // some redis endpoints get timeout, i kept all redis connections alive however it might not help
    "prefixes": [
        "0",
        "1"
    ],
    "concurrency": 2500, // how much a prefix can make callback (socket)
    "logger": false,
    "delete": false,
    "hmacSHA256s": ["..."]
}
```

# On mobile
Well I use typescript 5.7 version in termux with **SocksTun** and it works well
Its really tough for using it in mobile because you have to compile Impit for yourself
QA:
- Is it fast?: well it depends on your **infrastructure**, if your server has a limit that cuts off chunks n by n, if your server has a slow network interface speed, if your redis or s3 responds slowly, all of these are factors, if you want something really fast, well your message buses should be fast, and so as your internet and so as your servers
- But redis and s3 have latency and blablabla: Well everything has latency idiot, the whole backend of every website has latency by everything they use what you mean anyway
- Do you use this repository for your daily?: Yes all the day and i have good **infrastructure** which all of them are really really cheap

MAYBE i add a mechanism that you can use both s3 and redis, like sending your chunks with redis database and getting them with s3 and backwards, maybe i add udp ip spoof tunneling

TODO:
- better logging
- Forward secrecy, replay attack protection, key exchanges for http mode
- Deletion logic for redis similar to s3 removing flushdb/flushall

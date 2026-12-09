# Virtual Private Network over Redis/S3 Object Storage/CDN
This is a really simple VPN that uses Redis or AWS S3 Object storage as message bus and routes your traffic through your VPN server with it. It also have http mode, which is assumed you use a cdn for routing it.

# Features
- It uses chrome fingerprints for s3 and http modes
- Redis connection reconnect every n second
- Each connection exchanges key in redis and s3 mode from first

# Important
For backpressure and authentication you should use an api like this [https://github.com/Shayegan8/secap](https://github.com/Shayegan8/secap)
I didn't care about this much, so you should make backpressure yourself which can be made up with a simple number and connection closing anyway

# More Important
Encryption sucks, in all manner

# Installation
Put outside directory in your vps and run these commands
```
npm install
```
Then put your redis database string in config, use rediss database strings for enabling TLS encryptions
After that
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
- Key exchange should be with pub/priv keys making a symmetric key with exchange in each connection and also we should have a timer for doing this same thing for global symmetric key
- We should rely on iv for our encryption, because if someone just hijack our packet (in s3 and redis) It can ddos us by doing unneccessary cpu usage of decryption in our data listener 
- Iv shouldn't be random because it can collide, like if we have same ivs with same key they can decrypt chunks

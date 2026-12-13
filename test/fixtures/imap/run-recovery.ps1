param([string]$Image = 'plunk-local:step9-wire', [switch]$LiveCheck)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$root = Resolve-Path (Join-Path $PSScriptRoot '../../..')
$name = 'plunk-imap-wire-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$network = "$name-net"
$db = "$name-db"
$redis = "$name-redis"
$mail = "$name-mail"
$app = "$name-app"
$temp = Join-Path ([System.IO.Path]::GetTempPath()) $name
$control = Join-Path $temp 'control'
$cert = Join-Path $temp 'mailbox.crt'
$dbUrl = 'postgresql://postgres:fixture-db-password@db.fixture.test:5432/plunk_wire'
$containers = @()
$networkCreated = $false
$exitCode = 1

function Docker-Checked {
    Write-Host ('> docker ' + ($args -join ' '))
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command exited $LASTEXITCODE" }
}

function Wait-For([string]$Description, [scriptblock]$Condition, [int]$Seconds = 60) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    do {
        if (& $Condition) { return }
        Start-Sleep -Milliseconds 200
    } while ((Get-Date) -lt $deadline)
    throw "Timed out: $Description"
}

function Redis-RunId {
    $info = Docker-Checked exec $redis redis-cli --raw INFO server
    $id = $info | Where-Object { $_ -match '^run_id:[a-f0-9]{40}\s*$' }
    if (-not $id) { throw 'Missing Redis run_id' }
    return $id.Trim()
}

try {
    New-Item -ItemType Directory -Path $control | Out-Null
    Docker-Checked image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' $Image
    Docker-Checked network create --internal $network
    $networkCreated = $true
    Docker-Checked run -d --name $db --network $network --network-alias db.fixture.test `
        --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD=fixture-db-password -e POSTGRES_DB=plunk_wire postgres:16-alpine
    $containers += $db
    # Keep the container's network endpoint alive while stopping the actual Redis process.
    Docker-Checked run -d --name $redis --network $network --network-alias redis.fixture.test `
        --tmpfs /data --entrypoint sh redis:latest -c 'exec sleep infinity'
    $containers += $redis
    Docker-Checked exec $redis redis-server --daemonize yes --save 86400 1000000 --appendonly no
    $firstRedisId = Redis-RunId
    Docker-Checked run -d --name $mail --entrypoint sh `
        --mount "type=bind,source=$PSScriptRoot,target=/fixture,readonly" alpine:3.22 -c 'exec sleep infinity'
    $containers += $mail
    # Only package provisioning needs external networking. The mailbox runs internal-only.
    Docker-Checked exec $mail apk add --no-cache dovecot openssl
    Docker-Checked network connect --alias mailbox.fixture.test $network $mail
    Docker-Checked network disconnect bridge $mail
    Docker-Checked exec $mail sh -ec 'mkdir -p /srv/mail; chown 1000:1000 /srv/mail; openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj /CN=mailbox.fixture.test -addext subjectAltName=DNS:mailbox.fixture.test -keyout /tmp/mailbox.key -out /tmp/mailbox.crt'
    Docker-Checked exec -d $mail dovecot -F -c /fixture/dovecot.conf
    Docker-Checked cp "${mail}:/tmp/mailbox.crt" $cert
    Wait-For 'PostgreSQL' { & docker exec $db pg_isready -q -h 127.0.0.1 -U postgres -d plunk_wire; $LASTEXITCODE -eq 0 }
    Wait-For 'Dovecot TLS' { & docker exec $mail sh -c 'openssl s_client -connect 127.0.0.1:993 -servername mailbox.fixture.test -verify_hostname mailbox.fixture.test -verify_return_error -CAfile /tmp/mailbox.crt </dev/null >/dev/null 2>&1'; $LASTEXITCODE -eq 0 }
    Docker-Checked run --rm --network $network -e "DATABASE_URL=$dbUrl" -e "DIRECT_DATABASE_URL=$dbUrl" `
        --entrypoint /app/node_modules/.bin/prisma $Image migrate deploy --schema=/app/packages/db/prisma/schema.prisma
    $script = if ($LiveCheck) { '/fixture/live-check.mjs' } else { '/fixture/recovery-check.mjs' }
    Docker-Checked run -d --name $app --network $network --entrypoint node --env-file (Join-Path $root 'apps/api/.env.example') `
        -e "DATABASE_URL=$dbUrl" -e "DIRECT_DATABASE_URL=$dbUrl" -e REDIS_URL=redis://redis.fixture.test:6379/15 `
        -e AWS_SES_ACCESS_KEY_ID=fixture-no-ses -e AWS_SES_SECRET_ACCESS_KEY=fixture-no-ses `
        -e NODE_EXTRA_CA_CERTS=/tmp/mailbox.crt -e EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS=mailbox.fixture.test `
        -e 'EMAIL_ACCOUNT_ENCRYPTION_KEY=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef' `
        -e EMAIL_ACCOUNT_IMAP_JOBS_ENABLED=true -e AGENTS_ENABLED=false `
        --mount "type=bind,source=$PSScriptRoot,target=/fixture,readonly" `
        --mount "type=bind,source=$cert,target=/tmp/mailbox.crt,readonly" `
        --mount "type=bind,source=$control,target=/control" $Image $script
    $containers += $app
    if (-not $LiveCheck) {
        function Wait-Signal([string]$File) {
            Wait-For $File {
                if (Test-Path (Join-Path $control $File)) { return $true }
                if ((& docker inspect --format '{{.State.Running}}' $app) -ne 'true') { throw "Fixture exited before $File" }
                return $false
            }
        }
        Wait-Signal 'stop-redis'
        Docker-Checked exec $redis redis-cli SHUTDOWN NOSAVE
        & docker exec $redis sh -c 'redis-cli PING 2>&1'
        if ($LASTEXITCODE -ne 1) { throw "Expected stopped Redis PING exit 1, got $LASTEXITCODE" }
        Write-Host 'Stopped Redis PING exit: 1'
        New-Item -ItemType File (Join-Path $control 'redis-stopped') | Out-Null
        Wait-Signal 'start-redis'
        Docker-Checked exec $redis redis-server --daemonize yes --save 86400 1000000 --appendonly no
        $secondRedisId = Redis-RunId
        if ($firstRedisId -eq $secondRedisId) { throw 'Redis run_id did not change' }
        Write-Host "Redis $firstRedisId -> $secondRedisId"
        New-Item -ItemType File (Join-Path $control 'redis-started') | Out-Null
    }
    Wait-For 'fixture exit' { (& docker inspect --format '{{.State.Running}}' $app) -eq 'false' } 120
    $status = Docker-Checked wait $app
    Docker-Checked logs $app
    Write-Host "Fixture container exit: $status"
    $exitCode = [int]$status
} catch {
    Write-Host $_
    if ($containers -contains $app) { & docker logs $app }
} finally {
    if ($containers.Count) {
        # -v also removes anonymous image-declared volumes, if any.
        & docker rm -fv @containers
        if ($LASTEXITCODE -ne 0) { $exitCode = 1 }
    }
    if ($networkCreated) {
        & docker network rm $network
        if ($LASTEXITCODE -ne 0) { $exitCode = 1 }
    }
    if (Test-Path $temp) { Remove-Item -Recurse -Force $temp }
}
exit $exitCode

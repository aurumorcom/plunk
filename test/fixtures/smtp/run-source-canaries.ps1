param([string]$Image = 'plunk-local:mail-fixture')
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$root = Resolve-Path (Join-Path $PSScriptRoot '../../..')
$imap = Resolve-Path (Join-Path $PSScriptRoot '../imap')
$name = 'plunk-source-wire-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$network = "$name-net"
$db = "$name-db"
$redis = "$name-redis"
$mail = "$name-mail"
$app = "$name-app"
$temp = Join-Path ([System.IO.Path]::GetTempPath()) $name
$dbUrl = 'postgresql://postgres:fixture-db-password@db.fixture.test:5432/plunk_sources'
$containers = @()
$networkCreated = $false
$exitCode = 1

function Docker-Checked {
    Write-Host ('> docker ' + ($args -join ' '))
    & docker @args
    $status = $LASTEXITCODE
    Write-Host "docker exit: $status"
    if ($status -ne 0) { throw "Docker command exited $status" }
}

function Wait-For([string]$Description, [scriptblock]$Condition) {
    $deadline = (Get-Date).AddSeconds(60)
    do {
        if (& $Condition) { Write-Host "$Description ready (exit 0)"; return }
        Start-Sleep -Milliseconds 250
    } while ((Get-Date) -lt $deadline)
    throw "Timed out: $Description"
}

try {
    New-Item -ItemType Directory -Path $temp | Out-Null
    Docker-Checked image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' $Image
    Docker-Checked network create --internal $network
    $networkCreated = $true
    Docker-Checked run -d --name $db --network $network --network-alias db.fixture.test `
        --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD=fixture-db-password -e POSTGRES_DB=plunk_sources postgres:16-alpine
    $containers += $db
    Docker-Checked run -d --name $redis --network $network --network-alias redis.fixture.test --tmpfs /data redis:latest
    $containers += $redis
    Docker-Checked run -d --name $mail --entrypoint sh --mount "type=bind,source=$imap,target=/fixture,readonly" alpine:3.22 -c 'exec sleep infinity'
    $containers += $mail
    # Package provisioning only. Disconnect external networking before starting Dovecot.
    Docker-Checked exec $mail apk add --no-cache dovecot openssl
    Docker-Checked network connect --alias mailbox.fixture.test $network $mail
    Docker-Checked network disconnect bridge $mail
    Docker-Checked exec $mail sh -ec 'mkdir -p /srv/mail; chown 1000:1000 /srv/mail; for spec in mailbox smtp; do openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj /CN=$spec.fixture.test -addext subjectAltName=DNS:$spec.fixture.test -keyout /tmp/$spec.key -out /tmp/$spec.crt 2>/dev/null; done'
    Docker-Checked exec -d $mail dovecot -F -c /fixture/dovecot.conf
    foreach ($file in 'smtp.key', 'smtp.crt', 'mailbox.crt') { Docker-Checked cp "${mail}:/tmp/$file" (Join-Path $temp $file) }
    $bundle = (Get-Content -Raw (Join-Path $temp 'smtp.crt')) + (Get-Content -Raw (Join-Path $temp 'mailbox.crt'))
    Set-Content -Encoding ascii -NoNewline -Path (Join-Path $temp 'ca.pem') -Value $bundle
    Wait-For 'PostgreSQL' { & docker exec $db pg_isready -q -h 127.0.0.1 -U postgres -d plunk_sources; $LASTEXITCODE -eq 0 }
    Wait-For 'Redis' { (& docker exec $redis redis-cli ping) -eq 'PONG' -and $LASTEXITCODE -eq 0 }
    Wait-For 'Dovecot TLS' { & docker exec $mail sh -c 'openssl s_client -connect 127.0.0.1:993 -servername mailbox.fixture.test -verify_hostname mailbox.fixture.test -verify_return_error -CAfile /tmp/mailbox.crt </dev/null >/dev/null 2>&1'; $LASTEXITCODE -eq 0 }
    Docker-Checked run --rm --network $network -e "DATABASE_URL=$dbUrl" -e "DIRECT_DATABASE_URL=$dbUrl" `
        --entrypoint /app/node_modules/.bin/prisma $Image migrate deploy --schema=/app/packages/db/prisma/schema.prisma
    Docker-Checked create --name $app --network $network --add-host smtp.fixture.test:127.0.0.1 --entrypoint sh `
        --env-file (Join-Path $root 'apps/api/.env.example') -e "DATABASE_URL=$dbUrl" -e "DIRECT_DATABASE_URL=$dbUrl" `
        -e REDIS_URL=redis://redis.fixture.test:6379/15 -e AWS_SES_ACCESS_KEY_ID=fixture-no-ses -e AWS_SES_SECRET_ACCESS_KEY=fixture-no-ses `
        -e NODE_EXTRA_CA_CERTS=/tls/ca.pem -e 'EMAIL_ACCOUNT_ALLOWED_MAIL_HOSTS=mailbox.fixture.test,smtp.fixture.test' `
        -e 'EMAIL_ACCOUNT_ENCRYPTION_KEY=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef' `
        -e EMAIL_ACCOUNT_IMAP_JOBS_ENABLED=true -e AGENTS_ENABLED=true -e EMAIL_RATE_LIMIT_PER_SECOND=10 `
        --mount "type=bind,source=$PSScriptRoot,target=/fixture,readonly" --mount "type=bind,source=$temp,target=/tls,readonly" `
        $Image -ec 'exec timeout -k 5 90 node /fixture/source-canaries.mjs'
    $containers += $app
    Docker-Checked start -a $app
    $status = Docker-Checked inspect --format '{{.State.ExitCode}}' $app | Select-Object -Last 1
    if ([int]$status -ne 0) { throw "Canary container exited $status" }
    $exitCode = 0
} catch {
    Write-Host $_
} finally {
    if ($containers.Count) {
        & docker rm -fv @containers
        Write-Host "docker rm exit: $LASTEXITCODE"
        if ($LASTEXITCODE -ne 0) { $exitCode = 1 }
    }
    if ($networkCreated) {
        & docker network rm $network
        Write-Host "docker network rm exit: $LASTEXITCODE"
        if ($LASTEXITCODE -ne 0) { $exitCode = 1 }
    }
    if (Test-Path $temp) { Remove-Item -Recurse -Force $temp }
    Write-Host "Temporary TLS directory removed: $(-not (Test-Path $temp))"
}
exit $exitCode

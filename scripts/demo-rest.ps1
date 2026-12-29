# REST demo: auth flow, consent-based DMs and groups, roles, blocking.
# Requires a running server (./tasks.ps1 run) at $Base.
param([string]$Base = "http://127.0.0.1:8080")
$ErrorActionPreference = 'Stop'

function Post($path, $body, $token) {
    $h = @{}; if ($token) { $h.Authorization = "Bearer $token" }
    Invoke-RestMethod -Method Post "$Base$path" -Headers $h -ContentType application/json -Body ($body | ConvertTo-Json -Compress)
}
function Send($method, $path, $token, $body) {
    $args = @{ Method = $method; Uri = "$Base$path"; Headers = @{Authorization = "Bearer $token"} }
    if ($body) { $args.ContentType = 'application/json'; $args.Body = ($body | ConvertTo-Json -Compress) }
    Invoke-RestMethod @args
}
function Get-Json($path, $token) { Invoke-RestMethod "$Base$path" -Headers @{Authorization = "Bearer $token"} }
function Status($block) { try { & $block | Out-Null; 'ok' } catch { [int]$_.Exception.Response.StatusCode } }

$sfx = Get-Random
$alice = Post "/v1/auth/signup" @{username = "alice$sfx"; password = "password123"}
$bob   = Post "/v1/auth/signup" @{username = "bob$sfx"; password = "password123"}
$carol = Post "/v1/auth/signup" @{username = "carol$sfx"; password = "password123"}
$eve   = Post "/v1/auth/signup" @{username = "eve$sfx"; password = "password123"}
"signed up alice, bob, carol, eve"

$dm = Post "/v1/conversations/dm" @{user_id = $bob.user.id} $alice.access_token
"alice opens a DM with bob: members=$($dm.members.Count), invited=$($dm.invited.Count) (a message request)"
$dm2 = Post "/v1/conversations/dm" @{user_id = $alice.user.id} $bob.access_token
"bob opens the DM back (his consent): same id=$($dm.id -eq $dm2.id), members=$($dm2.members.Count)"

$g = Post "/v1/conversations/groups" @{title = "Team"; member_ids = @($bob.user.id)} $alice.access_token
"alice creates group 'Team'; bob invited=$($g.invited.Count)"
$inv = Get-Json "/v1/invitations" $bob.access_token
"bob's invitations: " + (($inv.invitations | ForEach-Object { "$($_.title) from $($_.invited_by_username)" }) -join ', ')
Post "/v1/invitations/$($g.id)/accept" @{} $bob.access_token | Out-Null
"bob accepts"

Send Patch "/v1/conversations/$($g.id)/members/$($bob.user.id)" $alice.access_token @{role = "admin"} | Out-Null
"alice promotes bob to admin"
Post "/v1/conversations/$($g.id)/members" @{user_id = $carol.user.id} $bob.access_token | Out-Null
"bob (admin) invites carol"
$r = Status { Get-Json "/v1/conversations/$($g.id)" $carol.access_token }
"carol reads the group before accepting -> $r"
Post "/v1/invitations/$($g.id)/accept" @{} $carol.access_token | Out-Null
"carol accepts"
$r = Status { Post "/v1/conversations/$($g.id)/members" @{user_id = $eve.user.id; role = "admin"} $carol.access_token }
"carol (member) tries to invite an admin -> $r"

Send Put "/v1/blocks/$($eve.user.id)" $carol.access_token | Out-Null
"carol blocks eve"
Post "/v1/conversations/dm" @{user_id = $carol.user.id} $eve.access_token | Out-Null
$inv = Get-Json "/v1/invitations" $carol.access_token
"eve opens a DM with carol: accepted silently for eve; carol's invitations=$($inv.invitations.Count)"

Send Delete "/v1/conversations/$($g.id)/members/$($carol.user.id)" $bob.access_token | Out-Null
"bob (admin) removes carol"
$r = Status { Get-Json "/v1/conversations/$($g.id)" $carol.access_token }
"carol reads the group after removal -> $r"

$detail = Get-Json "/v1/conversations/$($g.id)" $alice.access_token
"group members now: " + (($detail.members | ForEach-Object { "$($_.username)($($_.role))" }) -join ', ') + "; last_seq=$($detail.last_seq)"

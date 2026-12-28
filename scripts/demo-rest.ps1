# Task 2/3 demo: auth flow, DM and group membership over REST.
# Requires a running server (./tasks.ps1 run) at $Base.
param([string]$Base = "http://127.0.0.1:8080")
$ErrorActionPreference = 'Stop'

function Post($path, $body, $token) {
    $h = @{}; if ($token) { $h.Authorization = "Bearer $token" }
    Invoke-RestMethod -Method Post "$Base$path" -Headers $h -ContentType application/json -Body ($body | ConvertTo-Json -Compress)
}
function Get-Json($path, $token) { Invoke-RestMethod "$Base$path" -Headers @{Authorization = "Bearer $token"} }
function Status($block) { try { & $block | Out-Null; 'ok' } catch { [int]$_.Exception.Response.StatusCode } }

$sfx = Get-Random
$alice = Post "/v1/auth/signup" @{username = "alice$sfx"; password = "password123"}
$bob   = Post "/v1/auth/signup" @{username = "bob$sfx"; password = "password123"}
$carol = Post "/v1/auth/signup" @{username = "carol$sfx"; password = "password123"}
"signed up alice, bob, carol"

$dm = Post "/v1/conversations/dm" @{user_id = $bob.user.id} $alice.access_token
$dm2 = Post "/v1/conversations/dm" @{user_id = $alice.user.id} $bob.access_token
"DM $($dm.id) members=$($dm.members.Count); bob's create returned same id: $($dm.id -eq $dm2.id)"

$g = Post "/v1/conversations/groups" @{title = "Team"; member_ids = @($bob.user.id)} $alice.access_token
"group $($g.id) created by alice (role=$($g.role))"

Invoke-RestMethod -Method Patch "$Base/v1/conversations/$($g.id)/members/$($bob.user.id)" -Headers @{Authorization = "Bearer $($alice.access_token)"} -ContentType application/json -Body '{"role":"admin"}' | Out-Null
"alice promoted bob to admin"
Post "/v1/conversations/$($g.id)/members" @{user_id = $carol.user.id} $bob.access_token | Out-Null
"bob (admin) added carol"
$r = Status { Post "/v1/conversations/$($g.id)/members" @{user_id = $alice.user.id; role = "admin"} $carol.access_token }
"carol (member) tries to add an admin -> $r"
Invoke-RestMethod -Method Delete "$Base/v1/conversations/$($g.id)/members/$($carol.user.id)" -Headers @{Authorization = "Bearer $($bob.access_token)"} | Out-Null
"bob (admin) removed carol"
$r = Status { Get-Json "/v1/conversations/$($g.id)" $carol.access_token }
"carol reads the group after removal -> $r"

$detail = Get-Json "/v1/conversations/$($g.id)" $alice.access_token
"group members now: " + (($detail.members | ForEach-Object { "$($_.username)($($_.role))" }) -join ', ') + "; last_seq=$($detail.last_seq)"

# Decode bounded JSON emitted by the pinned Bazel and Forge fixture.
# Keep relevant strings in their JSON spelling; escaped evidence never
# matches the expected literal schema. Object keys must be plain names.
function refuse() { exit 1 }
function token(    c) {
    sub(/^[[:space:]]+/, "", input)
    c = substr(input, 1, 1)
    if (c != "" && index("{}[]:,", c)) {
        input = substr(input, 2)
        return c
    }
    if (!match(input, /^"([^"\\[:cntrl:]]|\\(["\\\/bfnrt]|u[[:xdigit:]][[:xdigit:]][[:xdigit:]][[:xdigit:]]))*"|^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?|^(true|false|null)/))
        refuse()
    c = substr(input, 1, RLENGTH)
    input = substr(input, RLENGTH + 1)
    return c
}
function value(path, part, depth,    key, n, next_part) {
    if (depth > 20 || ++nodes > 80000 || path in fields) refuse()
    fields[path] = part
    if (part == "{") {
        key = token()
        if (key == "}") return
        while (1) {
            if (key !~ /^"[A-Za-z_][A-Za-z0-9_]*"$/ || token() != ":") refuse()
            value(path "/" substr(key, 2, length(key) - 2), token(), depth + 1)
            next_part = token()
            if (next_part == "}") return
            if (next_part != ",") refuse()
            key = token()
        }
    }
    if (part == "[") {
        next_part = token()
        if (next_part == "]") return
        while (1) {
            value(path "/" n++, next_part, depth + 1)
            next_part = token()
            if (next_part == "]") return
            if (next_part != ",") refuse()
            next_part = token()
        }
    }
    if (part == "" || index("}]:,", part)) refuse()
}
function field(path) { return fields[path] }
function unquote(path,    val) {
    val = field(path)
    if (val !~ /^"[^"\\]*"$/) refuse()
    return substr(val, 2, length(val)-2)
}
function spawn(    path, name, hash, size, outcome, parts) {
    if (field("/mnemonic") != "\"Genrule\"" || field("/digest/hashFunctionName") != "\"SHA256\"" ||
        field("/listedOutputs") != "[" || "/listedOutputs/1" in fields) refuse()
    hash = unquote("/digest/hash")
    size = unquote("/digest/sizeBytes")
    path = unquote("/listedOutputs/0")
    if (length(hash) != 64 || hash !~ /^[0-9a-f]+$/ || hash !~ /[1-9a-f]/ ||
        size !~ /^[1-9][0-9]*$/ || length(size)>9 ||
        path !~ /^bazel-out\/[a-zA-Z0-9_-]+\/bin\/(hot|[ac]([0-9]|1[0-5]))\.bin$/) refuse()
    if (field("/runner") == "\"remote cache hit\"" && field("/cacheHit") == "true") outcome="hit"
    else if (field("/runner") == "\"local\"" && (!("/cacheHit" in fields) || field("/cacheHit") == "false")) outcome="local"
    else refuse()
    split(path, parts, "/")
    name=parts[4]
    sub(/\.bin$/, "", name)
    printf "%s\t%s\t%s\t%s\t%s\n", name, hash, size, outcome, path
}
# These quotas are intentionally tiny; compare exact integers.
function count(path, limit,    n) {
    n=unquote(path)
    if (n !~ /^(0|[1-9][0-9]*)$/ || length(n)>5 || n+0>limit) refuse()
    return n+0
}
function capacity(    p, i, used, indexed, objects, parts, logical_total, segment_total) {
    if (unquote("/placement/head_sha256") != head ||
        field("/placement/phase") != "\"active\"" || field("/placement/generation") != "0" ||
        field("/read_owners/schema") != "\"forge-disposable-capacity-v1\"" ||
        field("/read_owners/complete") != "true" || field("/read_owners/copies") != "1" ||
        field("/read_owners/observed_owners") != "4" || "/read_owners/owners/4" in fields) refuse()
    for (i=0; i<4; i++) {
        p="/read_owners/owners/" i
        if (field(p "/slot") != sprintf("%d", i) || field(p "/status") != "\"ok\"" ||
            field(p "/capacity/segment_writable") != "true" ||
            unquote(p "/capacity/bytes/limit") != "8191" ||
            unquote(p "/capacity/objects/limit") != "16" ||
            unquote(p "/capacity/parts/limit") != "16" ||
            unquote(p "/capacity/reserved_tail_bytes") != "0") refuse()
        used=count(p "/capacity/bytes/used",8191)
        indexed=count(p "/capacity/indexed_chunk_bytes",used)
        objects=count(p "/capacity/objects/used",16)
        parts=count(p "/capacity/parts/used",16)
        if (count(p "/capacity/committed_end_bytes",8191)!=used ||
            (i<2 && (indexed<4096 || !objects || !parts))) refuse()
        logical_total+=indexed
        segment_total+=used
    }
    if (count("/read_owners/totals/indexed_chunk_bytes",32764)!=logical_total) refuse()
    printf "%d\t%d\n", logical_total, segment_total
}
{ input = input $0 "\n" }
END {
    while (input ~ /[^[:space:]]/) {
        if (++rows > (mode=="spawn" ? 33 : 1) || token() != "{") refuse()
        for (key in fields) delete fields[key]
        value("", "{", 0)
        if (mode=="spawn") spawn()
        else if (mode=="capacity") capacity()
        else refuse()
    }
    if (!rows) refuse()
}

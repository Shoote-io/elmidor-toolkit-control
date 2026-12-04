
# =====================================================================
# KAYA NEXUS PERSONAL OS BOOTSTRAP
# PERSONAL DIGITAL ENVIRONMENT / SAFETY WORKER
# =====================================================================

[CmdletBinding()]
param(
    [string]$CommandFile = '',
    [string]$ExecutionId = ''
)

$ErrorActionPreference = 'Stop'

# =====================================================================
# 1. VERSION / CONTEXT
# =====================================================================

$WorkerVersion = '1.1.0'
$ArchitectureVersion = '1.0.0'

$StartedAt = (Get-Date).ToUniversalTime().ToString('o')

$ContextPath = $env:NEXUS_CONTEXT_PATH

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw 'NEXUS_CONTEXT_PATH_NOT_CONFIGURED'
}

if (!(Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    throw "NEXUS_CONTEXT_NOT_FOUND: $ContextPath"
}

$Context = Get-Content `
    -LiteralPath $ContextPath `
    -Raw `
    -Encoding UTF8 | ConvertFrom-Json

if (
    $null -eq $Context.PATHS -or
    [string]::IsNullOrWhiteSpace([string]$Context.PATHS.ROOT)
) {
    throw 'NEXUS_CONTEXT_ROOT_NOT_DEFINED'
}

$KayaRoot = [string]$Context.PATHS.ROOT

$PersonalOSRoot = Join-Path `
    $KayaRoot `
    'ENTITY\PROFILE\PERSONAL-OS'

$RuntimeRoot = if (
    $Context.PATHS.RUNTIME -and
    -not [string]::IsNullOrWhiteSpace([string]$Context.PATHS.RUNTIME)
) {
    [string]$Context.PATHS.RUNTIME
}
else {
    Join-Path $KayaRoot 'RUNTIME'
}

$LogRoot = if (
    $Context.PATHS.LOGS -and
    -not [string]::IsNullOrWhiteSpace([string]$Context.PATHS.LOGS)
) {
    [string]$Context.PATHS.LOGS
}
else {
    Join-Path $RuntimeRoot 'LOGS'
}

$SignalRoot = if (
    $Context.PATHS.SIGNALS -and
    -not [string]::IsNullOrWhiteSpace([string]$Context.PATHS.SIGNALS)
) {
    [string]$Context.PATHS.SIGNALS
}
else {
    Join-Path $RuntimeRoot 'BUS\signals'
}

$LogPath = Join-Path `
    $LogRoot `
    'bootstrap.personal-os.log'

$CommandId = ''
$PersonalOSId = ''

# =====================================================================
# 2. LOGGING
# =====================================================================

function Write-WorkerLog {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Level,

        [Parameter(Mandatory = $true)]
        [string]$Message
    )

    $Timestamp = (Get-Date).ToUniversalTime().ToString('o')

    Add-Content `
        -LiteralPath $LogPath `
        -Value "[$Timestamp][$Level][PERSONAL-OS] $Message" `
        -Encoding UTF8
}

# =====================================================================
# 3. COMMAND CONTEXT
# =====================================================================

function Import-CommandContext {

    if ([string]::IsNullOrWhiteSpace($CommandFile)) {
        return
    }

    if (!(Test-Path -LiteralPath $CommandFile -PathType Leaf)) {
        throw "COMMAND_FILE_NOT_FOUND: $CommandFile"
    }

    $Command = Get-Content `
        -LiteralPath $CommandFile `
        -Raw `
        -Encoding UTF8 | ConvertFrom-Json

    if ($Command.command_id) {
        $script:CommandId = [string]$Command.command_id
    }
}

# =====================================================================
# 4. DIRECTORY / JSON SAFETY
# =====================================================================

function Ensure-Directory {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    if (!(Test-Path -LiteralPath $Path -PathType Container)) {

        New-Item `
            -ItemType Directory `
            -Path $Path `
            -Force | Out-Null

        Write-WorkerLog 'INFO' "DIRECTORY_CREATED $Path"
    }
}

function Ensure-JsonFile {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path,

        [Parameter(Mandatory = $true)]
        [object]$Data
    )

    if (Test-Path -LiteralPath $Path -PathType Leaf) {
        Write-WorkerLog 'INFO' "EXISTING_FILE_PRESERVED $Path"
        return
    }

    $Directory = Split-Path -Parent $Path

    Ensure-Directory -Path $Directory

    $Json = ConvertTo-Json `
        -InputObject $Data `
        -Depth 30

    $TempPath = "$Path.tmp"

    Set-Content `
        -LiteralPath $TempPath `
        -Value $Json `
        -Encoding UTF8

    Move-Item `
        -LiteralPath $TempPath `
        -Destination $Path `
        -Force

    Write-WorkerLog 'INFO' "FILE_CREATED $Path"
}

# =====================================================================
# 4B. SAFE TEXT / PLACEHOLDER FILE CREATION
# =====================================================================

function Ensure-TextFile {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path,

        [Parameter(Mandatory = $true)]
        [AllowEmptyString()]
        [string]$Content
    )

    if (Test-Path -LiteralPath $Path -PathType Leaf) {
        Write-WorkerLog 'INFO' "EXISTING_FILE_PRESERVED $Path"
        return $false
    }

    $Directory = Split-Path -Parent $Path
    Ensure-Directory -Path $Directory

    $Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($Path, $Content, $Utf8NoBom)

    Write-WorkerLog 'INFO' "PLACEHOLDER_CREATED $Path"
    return $true
}

# =====================================================================
# 5. WORKER SIGNAL
# =====================================================================

function Write-WorkerSignal {
    param(
        [string]$Status,
        [int]$Progress,
        [string]$Note,
        [object]$Result = $null
    )

    if ([string]::IsNullOrWhiteSpace($ExecutionId)) {
        return
    }

    $Signal = [ordered]@{
        command_id = $CommandId
        execution_id = $ExecutionId
        phase = 'worker'
        engine = 'personal-os'
        status = $Status
        progress = $Progress
        note = $Note
        result = $Result
        timestamp = (Get-Date).ToUniversalTime().ToString('o')
    }

    $SignalPath = Join-Path `
        $SignalRoot `
        "$ExecutionId.worker.json"

    $TempPath = "$SignalPath.tmp"

    $Json = ConvertTo-Json `
        -InputObject $Signal `
        -Depth 30

    Set-Content `
        -LiteralPath $TempPath `
        -Value $Json `
        -Encoding UTF8

    Move-Item `
        -LiteralPath $TempPath `
        -Destination $SignalPath `
        -Force
}

# =====================================================================
# 6. PERSONAL OS DIRECTORY MAP
# =====================================================================

function Initialize-DirectoryStructure {

    $Directories = @(

        # Personal OS domains
        'SYSTEM'
        'DATA'
        'LIFE'
        'SERVICES'
        'LOGS'
        'CONNECTIONS'
        'TOOLS'
        'WORKSPACES'
        'STATE'

        # life domains
        'LIFE\activity'

        # Connection domains
        'CONNECTIONS\accounts'
        'CONNECTIONS\services'
        'CONNECTIONS\integrations'

        # services domains
        'SERVICES\media'
        'SERVICES\notes'
        'SERVICES\documents'

        # workspaces domains
        'WORKSPACES\work'
        'WORKSPACES\personal'

        # state domains
        'STATE\archive'
        'STATE\inbox'

        # tools domains
        'TOOLS\downloads'
        'TOOLS\media'
        'TOOLS\projects'

        # data domains
        'DATA\prompts'
        'DATA\library'

    )

    foreach ($RelativePath in $Directories) {

        $FullPath = Join-Path `
            $PersonalOSRoot `
            $RelativePath

        Ensure-Directory -Path $FullPath
    }
}

# =====================================================================
# 6B. MEDIA WORKER / PUBLISHER PLACEHOLDERS
# =====================================================================

function Initialize-MediaPlaceholders {

    # All paths below are relative to PERSONAL-OS root.
    # Existing files are NEVER overwritten. Credentials are empty templates only.
    $Created = New-Object System.Collections.Generic.List[string]

    $videoinspector = @'
import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path


def inspect_video(video_path: str) -> dict:
    path = Path(video_path).expanduser().resolve()

    if not path.is_file():
        raise FileNotFoundError(f"VIDEO_NOT_FOUND: {path}")

    result = {
        "fileName": path.name,
        "filePath": str(path),
        "extension": path.suffix.lower(),
        "sizeBytes": path.stat().st_size,
        "durationSeconds": None,
        "width": None,
        "height": None,
        "frameRate": None,
        "videoCodec": None,
        "audioCodec": None,
        "containerFormat": None,
        "inspectionStatus": "PARTIAL",
        "inspector": "filesystem"
    }

    ffprobe = shutil.which("ffprobe")

    if not ffprobe:
        result["inspectionNote"] = (
            "FFPROBE_NOT_FOUND: only filesystem metadata is available"
        )
        return result

    command = [
        ffprobe,
        "-v", "error",
        "-show_entries",
        "format=format_name,duration:"
        "stream=codec_type,codec_name,width,height,avg_frame_rate",
        "-of", "json",
        str(path)
    ]

    completed = subprocess.run(
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
        check=False
    )

    if completed.returncode != 0:
        message = completed.stderr.strip() or "FFPROBE_FAILED"
        raise RuntimeError(message)

    data = json.loads(completed.stdout)
    format_data = data.get("format", {})
    streams = data.get("streams", [])

    result["containerFormat"] = format_data.get("format_name")

    duration = format_data.get("duration")
    if duration is not None:
        result["durationSeconds"] = float(duration)

    for stream in streams:
        codec_type = stream.get("codec_type")

        if codec_type == "video" and result["videoCodec"] is None:
            result["videoCodec"] = stream.get("codec_name")
            result["width"] = stream.get("width")
            result["height"] = stream.get("height")

            frame_rate = stream.get("avg_frame_rate")
            if frame_rate and frame_rate != "0/0":
                numerator, denominator = frame_rate.split("/", 1)
                denominator = float(denominator)
                if denominator:
                    result["frameRate"] = round(
                        float(numerator) / denominator, 3
                    )

        elif codec_type == "audio" and result["audioCodec"] is None:
            result["audioCodec"] = stream.get("codec_name")

    result["inspector"] = "ffprobe"
    result["inspectionStatus"] = (
        "COMPLETE" if result["videoCodec"] else "PARTIAL"
    )

    return result


def main():
    parser = argparse.ArgumentParser(
        description="Inspect technical video metadata and return JSON."
    )
    parser.add_argument("--video", required=True, help="Video file path")
    args = parser.parse_args()

    try:
        result = inspect_video(args.video)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        error = {
            "inspectionStatus": "FAILED",
            "errorType": type(exc).__name__,
            "error": str(exc)
        }
        print(json.dumps(error, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
'@

    $metadataengine = @'
import argparse
import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path


def load_json(path):
    with Path(path).open("r", encoding="utf-8-sig") as handle:
        return json.load(handle)


def normalize_text(value):
    if value is None:
        return ""
    if isinstance(value, (list, tuple, set)):
        value = " ".join(str(item) for item in value)
    return re.sub(r"\s+", " ", str(value)).strip()


def make_slug(value):
    value = normalize_text(value).lower()
    value = re.sub(r"[^\w.-]+", "-", value, flags=re.UNICODE)
    return value.strip("-") or "video"


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def unique_strings(values, max_items=None):
    result, seen = [], set()
    for value in values or []:
        item = normalize_text(value)
        if not item:
            continue
        key = item.casefold()
        if key not in seen:
            result.append(item)
            seen.add(key)
        if max_items is not None and len(result) >= max_items:
            break
    return result


GENERIC_SUBJECTS = {
    "", "kaya video | automatic publishing", "automatic publishing", "video", "untitled", "kaya video"
}
GENERIC_SUMMARIES = {
    "", "automatic video publishing", "video",
    "this video is part of a kaya-managed digital workflow. publication metadata is generated automatically. this is a general description and does not claim to identify specific on-screen content.",
}

TITLE_ANGLES = [
    "Exploring {topic}", "A Practical Look at {topic}", "{topic} for Digital Workflows",
    "Ideas in {topic}", "Understanding {topic}", "Building with {topic}",
    "{topic}: Tools, Ideas, and Workflows", "A Digital Perspective on {topic}",
    "Exploring New Ways to Work with {topic}", "{topic} and Digital Productivity",
    "Practical Ideas for {topic}", "Technology, Ideas, and {topic}",
]
DESCRIPTION_OPENERS = [
    "{page} explores {topic} and practical digital workflows.",
    "A channel publication from {page} focused on {topic} and digital productivity.",
    "Explore practical ideas around {topic} with {page}.",
    "This {page} publication connects with the channel's focus on {topic} and digital tools.",
    "A practical technology perspective from {page}, covering themes such as {topic}.",
    "{page} shares ideas connected to {topic}, automation, and digital work.",
    "This post fits {page}'s wider focus on {topic} and useful digital systems.",
    "Discover the wider technology themes behind {page}, including {topic}.",
]
DESCRIPTION_CLOSERS = [
    "Follow {page} for more posts about technology, automation, and digital workflows.",
    "Stay connected with {page} for more ideas on practical technology and digital productivity.",
    "More explorations of technology and automation are part of the {page} publishing series.",
    "Keep exploring digital tools, automation, and new ways of working with {page}.",
    "Discover more technology and workflow topics through {page}.",
    "The {page} series continues with practical themes in technology, AI, and digital systems.",
]


def stable_index(seed, length, salt=""):
    digest = hashlib.sha256(f"{seed}:{salt}".encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big") % length


def compact_topic(niche, keywords, seed="nexus"):
    """Choose a meaningful topic from the configured channel profile, not guessed video content."""
    candidates = unique_strings(
        list(keywords or []) + [part.strip() for part in re.split(r"[,;|]", normalize_text(niche)) if part.strip()],
        max_items=40,
    )
    excluded = {"and", "or", "kaya", "nexus", "kaya-nexus", "technology, ai, automation, and digital workflows"}
    candidates = [
        item for item in candidates
        if len(item) <= 42 and item.casefold() not in excluded
        and not item.casefold().startswith("kaya")
        and not item.casefold().startswith("nexus")
    ]
    if not candidates:
        return "Technology and Digital Workflows"
    # Deterministic per-file selection gives variety without adding arbitrary hash text to the title.
    return candidates[stable_index(seed, len(candidates), "topic")]


def fallback_content_label(page_name, niche):
    page_name = normalize_text(page_name) or "NEXUS"
    niche = normalize_text(niche) or "Technology, AI, and automation"
    return f"{page_name} | {niche}"


def is_generic_subject(subject):
    return normalize_text(subject).casefold() in GENERIC_SUBJECTS


def is_generic_summary(summary):
    return normalize_text(summary).casefold() in GENERIC_SUMMARIES


def make_title(subject, page_name, niche, title_limit, seed="nexus", keywords=None):
    subject = normalize_text(subject)
    page_name = normalize_text(page_name) or "NEXUS"
    if subject and not is_generic_subject(subject):
        core = subject
    else:
        topic = compact_topic(niche, keywords or [], seed=seed)
        core = TITLE_ANGLES[stable_index(seed, len(TITLE_ANGLES), "title")].format(topic=topic)
    title = core if page_name.casefold() in core.casefold() else f"{core} | {page_name}"
    title = re.sub(r"\s+", " ", title).strip(" |:-")
    if len(title) > title_limit:
        suffix = f" | {page_name}"
        if len(suffix) < title_limit and title.casefold().endswith(suffix.casefold()):
            title = title[:title_limit-len(suffix)].rstrip(" |:-") + suffix
        else:
            title = title[:title_limit].rstrip(" |:-")
    return title or "NEXUS Video"


def build_description(summary, subject, page_name, audience, keywords, niche="", seed="nexus", brand_description="", platform="youtube"):
    summary = normalize_text(summary)
    subject = normalize_text(subject)
    page_name = normalize_text(page_name) or "NEXUS"
    topic = compact_topic(niche, keywords, seed=seed)

    if summary and not is_generic_summary(summary):
        opening = summary
    elif subject and not is_generic_subject(subject):
        opening = f"{subject}. This description uses the supplied topic and avoids claims about unverified on-screen details."
    else:
        opening = DESCRIPTION_OPENERS[stable_index(seed, len(DESCRIPTION_OPENERS), "opening")].format(page=page_name, topic=topic)
        opening += " Channel-level metadata only; no unverified on-screen details are asserted."

    brand = normalize_text(brand_description)
    brand = re.sub(r"\s*Content should be clear, useful, accurate, and focused on the actual subject of each video\.?\s*", " ", brand, flags=re.I).strip()
    # Avoid repeating the page's generic brand copy if it is already present in the opening.
    parts = [opening]
    if audience:
        audience_short = normalize_text(audience)
        audience_short = audience_short.replace("people interested in practical technology and automation", "people interested in practical digital work")
        parts.append(f"For: {audience_short}.")
    selected = [item for item in unique_strings(keywords or [], max_items=30)
                if item.casefold() not in {"nexus", "kaya", "kaya-nexus"}]
    if selected:
        offset = stable_index(seed, len(selected), "keyword-order")
        rotated = selected[offset:] + selected[:offset]
        parts.append("Topics: " + ", ".join(rotated[:4]) + ".")
    # Avoid repeating the full brand paragraph; page name, audience, and topics already carry the profile context.
    if platform == "facebook":
        parts.append(f"More practical technology and digital workflow content from {page_name}.")
    else:
        parts.append(DESCRIPTION_CLOSERS[stable_index(seed, len(DESCRIPTION_CLOSERS), "closing")].format(page=page_name))
    return "\n\n".join(part for part in parts if part)


def normalize_hashtag(value):
    value = normalize_text(value).lstrip("#")
    value = re.sub(r"\s+", "", value)
    value = re.sub(r"[^\w]", "", value, flags=re.UNICODE)
    return f"#{value}" if value else ""


def build_metadata(args):
    video = Path(args.video).expanduser().resolve()
    if not video.is_file():
        raise FileNotFoundError(f"VIDEO_NOT_FOUND: {video}")

    profile = load_json(args.profile)
    if not isinstance(profile, dict):
        raise ValueError("PROFILE_MUST_BE_JSON_OBJECT")
    if profile.get("enabled", True) is False:
        raise ValueError("METADATA_PROFILE_DISABLED")

    inspection = load_json(args.inspection) if args.inspection else {}
    if not isinstance(inspection, dict):
        raise ValueError("INSPECTION_MUST_BE_JSON_OBJECT")

    subject = normalize_text(args.subject)
    summary = normalize_text(args.summary)

    page = profile.get("page", {}) or {}
    content = profile.get("content", {}) or {}
    rules = profile.get("rules", {}) or {}
    platform_config = profile.get("platforms", {}) or {}

    page_name = normalize_text(page.get("name")) or "NEXUS"
    niche = normalize_text(page.get("niche")) or "Technology, AI, and automation"
    audience = normalize_text(page.get("audience"))
    brand_description = normalize_text(page.get("brandDescription"))
    language = normalize_text(args.language or content.get("defaultLanguage") or "en")
    supported_languages = content.get("supportedLanguages", [])
    if supported_languages and language not in supported_languages:
        # Keep an explicit caller-supplied language, but don't silently claim profile support.
        if not args.language:
            language = normalize_text(content.get("defaultLanguage")) or "en"

    keywords = unique_strings(content.get("keywords", []), max_items=30)
    profile_hashtags = unique_strings(content.get("hashtags", []), max_items=20)

    if rules.get("requireContentSummary", True) and not summary:
        # A useful, honest fallback is permitted because the current pipeline may not
        # provide a content summary. Do not pretend it describes unseen video content.
        summary = ""
    if content.get("subjectRequired", True) and not subject:
        subject = ""

    title_limit = int(platform_config.get("youtube", {}).get("titleMaxLength", 100))
    if title_limit < 20:
        raise ValueError("YOUTUBE_TITLE_LIMIT_TOO_SMALL")

    title_seed = subject if subject and not is_generic_subject(subject) else ""
    file_hash = sha256_file(video)
    if video.stat().st_size == 0:
        raise ValueError("VIDEO_FILE_EMPTY")
    title = make_title(title_seed, page_name, niche, title_limit, seed=file_hash, keywords=keywords)
    description = build_description(
        summary=summary,
        subject=subject if subject and not is_generic_subject(subject) else "",
        page_name=page_name,
        audience=audience,
        keywords=keywords,
        niche=niche,
        seed=file_hash,
        brand_description=brand_description,
        platform="youtube",
    )

    if not title:
        raise ValueError("GENERATED_TITLE_EMPTY")
    if not description:
        raise ValueError("GENERATED_DESCRIPTION_EMPTY")

    workflow_tags = ["NEXUS", "KAYA", "technology", "AI", "automation", "digital workflows", "productivity", "digital systems", "content publishing"]
    if page_name:
        workflow_tags.append(page_name)
    if niche:
        workflow_tags.extend(
        re.sub(r"^(and|or)\s+", "", item.strip(), flags=re.I)
        for item in re.split(r"[,;|]", niche)
        if item.strip()
    )
    workflow_tags.extend(keywords)
    # Subject tokens add per-video variation without inventing a topic.
    if subject and not is_generic_subject(subject):
        workflow_tags.extend(re.findall(r"[\w#-]+", subject, flags=re.UNICODE))

    youtube_tags = unique_strings(
        [tag.lstrip("#") for tag in workflow_tags if normalize_text(tag)],
        max_items=30,
    )
    hashtags = unique_strings(
        [normalize_hashtag(tag) for tag in profile_hashtags + ["NEXUS", "Technology", "AI", "Automation"]],
        max_items=12,
    )

    base = {
        "schemaVersion": "1.0",
        "generator": "KAYA.MetadataEngine",
        "recordId": normalize_text(args.record_id) or file_hash[:16],
        "fileName": video.name,
        "filePath": str(video),
        "sha256": file_hash,
        "subject": subject if subject and not is_generic_subject(subject) else fallback_content_label(page_name, niche),
        "engineVersion": "1.3.0",
        "summary": summary or (
            "A video in the NEXUS technology and automation workflow. "
            "The exact on-screen subject has not been analyzed by this metadata engine."
        ),
        "language": language,
        "profileId": normalize_text(profile.get("profileId")) or "default",
        "generatedAt": datetime.now().astimezone().isoformat(),
        "generatedAtUtc": datetime.now(timezone.utc).isoformat(),
        "validation": {
            "fileExists": True,
            "fileNonEmpty": video.stat().st_size > 0,
            "titlePresent": bool(title),
            "titleWithinLimit": len(title) <= title_limit,
            "descriptionPresent": bool(description),
            "tagsPresent": bool(youtube_tags),
            "sha256Present": bool(file_hash),
            "sha256FormatValid": bool(re.fullmatch(r"[0-9a-f]{64}", file_hash)),
            "schemaVersionPresent": True,
            "recordIdPresent": bool(normalize_text(args.record_id) or file_hash[:16]),
        },
        "technical": inspection,
        "publicationWorkflow": {
            "trigger": "WhatsApp command",
            "steps": [
                "discover eligible video",
                "prepare video for publishing",
                "generate metadata",
                "validate metadata and publishing configuration",
                "submit upload job to configured platform",
            ],
            "manualHandlingExpected": False,
            "uploadConfirmedByMetadataEngine": False,
        },
    }

    results = {}

    youtube_cfg = platform_config.get("youtube", {})
    if youtube_cfg.get("enabled", True):
        youtube_metadata = {
            **base,
            "platform": "youtube",
            "title": title,
            "description": description,
            "tags": youtube_tags if youtube_cfg.get("tagsEnabled", True) else [],
            "categoryId": str(args.category_id or "22"),
            "privacyStatus": args.privacy or "unlisted",
            "defaultLanguage": language,
        }
        youtube_metadata["validation"] = dict(base["validation"])
        if youtube_cfg.get("descriptionEnabled", True):
            youtube_metadata["description"] += "\n\n" + " ".join(hashtags)
        else:
            youtube_metadata["description"] = ""
        youtube_metadata["validation"].update({
            "platformPresent": youtube_metadata["platform"] == "youtube",
            "descriptionPresent": bool(youtube_metadata["description"]),
            "tagsPresent": bool(youtube_metadata["tags"]),
            "titleWithinLimit": len(youtube_metadata["title"]) <= title_limit,
        })
        results["youtube"] = youtube_metadata

    facebook_cfg = platform_config.get("facebook", {})
    if facebook_cfg.get("enabled", True):
        facebook_description = build_description(
            summary=summary,
            subject=subject if subject and not is_generic_subject(subject) else "",
            page_name=page_name,
            audience=audience,
            keywords=keywords,
            niche=niche,
            seed=file_hash,
            brand_description=brand_description,
            platform="facebook",
        )
        if facebook_cfg.get("hashtagsEnabled", True) and hashtags:
            facebook_description += "\n\n" + " ".join(hashtags)

        results["facebook"] = {
            **base,
            "platform": "facebook",
            "title": title,
            "message": title,
            "description": facebook_description if facebook_cfg.get("descriptionEnabled", True) else "",
            "tags": youtube_tags if facebook_cfg.get("hashtagsEnabled", True) else [],
            "hashtags": hashtags if facebook_cfg.get("hashtagsEnabled", True) else [],
            "language": language,
        }
        results["facebook"]["validation"] = dict(base["validation"])
        results["facebook"]["validation"].update({
            "platformPresent": results["facebook"]["platform"] == "facebook",
            "descriptionPresent": bool(results["facebook"]["description"]),
            "tagsPresent": bool(results["facebook"]["tags"]),
        })

    if not results:
        raise ValueError("NO_PLATFORMS_ENABLED")

    output_root = Path(args.output).expanduser().resolve()
    record_id = make_slug(base["recordId"])
    output_dir = output_root / record_id
    output_dir.mkdir(parents=True, exist_ok=True)

    written = []
    for platform, metadata in results.items():
        destination = output_dir / f"{platform}.json"
        temporary = destination.with_suffix(".json.tmp")
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            json.dump(metadata, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
        temporary.replace(destination)
        written.append(str(destination))

    return {
        "status": "SUCCESS",
        "recordId": base["recordId"],
        "sha256": base["sha256"],
        "title": title,
        "descriptionGenerated": bool(description),
        "tagsGenerated": bool(youtube_tags),
        "files": written,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Generate per-platform publishing metadata for the NEXUS automated workflow."
    )
    parser.add_argument("--video", required=True)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--subject", required=True)
    parser.add_argument("--summary", required=True)
    parser.add_argument("--inspection")
    parser.add_argument("--record-id", default="")
    parser.add_argument("--language", default="")
    parser.add_argument("--category-id", default="22")
    parser.add_argument("--privacy", default="unlisted")
    args = parser.parse_args()

    try:
        result = build_metadata(args)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({
            "status": "FAILED",
            "errorType": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
'@

    $analyzervideo = @'
# ============================================================
# KAYA PERSONAL OS — VIDEO FORENSIC ANALYZER
# ============================================================
#
# ROLE:
#   Internal analysis engine used by:
#
#       video.analyzer.ps1
#
# RESPONSIBILITY:
#   - Calculate SHA256
#   - Detect duplicates
#   - Probe video with FFprobe
#   - Extract video/audio metadata
#   - Detect anomalies
#   - Estimate compression state
#   - Detect possible upscale
#   - Detect VFR
#   - Evaluate integrity
#   - Produce pipeline decision
#
# THIS SCRIPT DOES NOT:
#   - orchestrate workers
#   - move files
#   - publish media
#   - communicate directly with Nexus
#
# ============================================================

import csv
import hashlib
import json
import os
import subprocess
import sys
import uuid
from datetime import datetime


# ============================================================
# CONFIGURATION
# ============================================================

PERSONAL_OS_ROOT = os.environ.get(
    "KAYA_PERSONAL_OS_ROOT",
    r"C:\KAYA\ENTITY\PROFILE\PERSONAL-OS"
)

DATA_ROOT = os.path.join(
    PERSONAL_OS_ROOT,
    "DATA",
    "media"
)

REGISTRY_ROOT = os.path.join(
    DATA_ROOT,
    "registry"
)

CSV_PATH = os.path.join(
    REGISTRY_ROOT,
    "video.registry.csv"
)


# ============================================================
# REGISTRY SCHEMA
# ============================================================

FIELDNAMES = [
    "RecordID",
    "Date",
    "SHA256",
    "FileName",
    "FileSizeMB",

    "DuplicateFlag",
    "DuplicateOfHash",

    "DurationSec",
    "NbFrames",

    "VideoCodec",
    "VideoProfile",
    "VideoLevel",

    "Width",
    "Height",

    "FPS_avg",
    "FPS_real",
    "IsVFR",

    "BitrateKbps",
    "BitratePerPixel",

    "PixelFormat",
    "FieldOrder",

    "ColorRange",
    "ColorPrimaries",
    "ColorTransfer",
    "ColorSpace",
    "HDRFlag",

    "HasAudio",
    "AudioCodec",
    "AudioBitrateKbps",
    "AudioChannels",
    "AudioLayout",
    "SampleRate",

    "ContainerFormat",
    "FormatBitrateKbps",

    "CreationTime",
    "EncoderTag",
    "CopyrightTag",
    "HandlerName",

    "CompressionLevelEstimate",
    "SpeedStateEstimate",

    "UpscaleSuspect",
    "BitrateAnomaly",

    "IntegrityScore",
    "SuspiciousFlags",

    "PipelineStateDetected",
    "Repairable",
    "CriticalCorruption",

    "FinalDecision"
]


# ============================================================
# RUNTIME CACHE
# ============================================================

EXISTING_HASHES = None


# ============================================================
# DIRECTORY INITIALIZATION
# ============================================================

def ensure_directories():

    os.makedirs(REGISTRY_ROOT, exist_ok=True)


# ============================================================
# FILE HASH
# ============================================================

def sha256_file(path):

    digest = hashlib.sha256()

    with open(path, "rb") as file:

        for chunk in iter(
            lambda: file.read(4 * 1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


# ============================================================
# FFPROBE
# ============================================================

def run_ffprobe(path):

    command = [
        "ffprobe",
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        path
    ]

    try:

        result = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace"
        )

    except Exception:

        return None

    if result.returncode != 0:
        return None

    try:

        return json.loads(result.stdout)

    except Exception:

        return None


# ============================================================
# SAFE CONVERSION
# ============================================================

def safe_float(value):

    try:
        return float(value)

    except Exception:
        return 0.0


# ============================================================
# FPS PARSER
# ============================================================

def parse_fps(expression):

    try:

        numerator, denominator = expression.split("/")

        numerator = float(numerator)
        denominator = float(denominator)

        if denominator == 0:
            return 0.0

        return numerator / denominator

    except Exception:

        return 0.0


# ============================================================
# CSV INITIALIZATION
# ============================================================

def ensure_csv():
    """Create or normalize the registry as strict semicolon-delimited CSV."""

    ensure_directories()

    if not os.path.exists(CSV_PATH) or os.path.getsize(CSV_PATH) == 0:
        with open(CSV_PATH, "w", newline="", encoding="utf-8-sig") as file:
            writer = csv.DictWriter(
                file,
                fieldnames=FIELDNAMES,
                delimiter=";",
                extrasaction="ignore",
                lineterminator="\n"
            )
            writer.writeheader()
        return

    # Existing installations may have a comma-delimited registry.
    # Detect the current delimiter and migrate rows without losing values.
    with open(CSV_PATH, "r", newline="", encoding="utf-8-sig") as file:
        first_line = file.readline()
        current_delimiter = ";" if first_line.count(";") >= first_line.count(",") else ","
        if current_delimiter == ";":
            return
        file.seek(0)
        reader = csv.DictReader(file, delimiter=current_delimiter)
        existing_rows = list(reader)

    temporary_path = CSV_PATH + ".tmp"
    with open(temporary_path, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=FIELDNAMES,
            delimiter=";",
            extrasaction="ignore",
            lineterminator="\n"
        )
        writer.writeheader()
        for existing_row in existing_rows:
            writer.writerow({
                field: existing_row.get(field, "")
                for field in FIELDNAMES
            })

    os.replace(temporary_path, CSV_PATH)


# ============================================================
# LOAD EXISTING HASHES
# ============================================================

def load_hashes():

    global EXISTING_HASHES

    if EXISTING_HASHES is not None:
        return EXISTING_HASHES

    hashes = set()

    if not os.path.exists(CSV_PATH):

        EXISTING_HASHES = hashes

        return hashes

    try:

        with open(
            CSV_PATH,
            newline="",
            encoding="utf-8"
        ) as file:

            reader = csv.DictReader(file, delimiter=";")

            for row in reader:

                file_hash = row.get("SHA256", "").strip()

                if file_hash:
                    hashes.add(file_hash)

    except Exception:

        pass

    EXISTING_HASHES = hashes

    return hashes


# ============================================================
# ANALYSIS RESULT STORAGE
# ============================================================

# ============================================================
# MINIMAL RESULT
# ============================================================

def minimal(
    record_id,
    filepath,
    size_mb,
    file_hash,
    duplicate_flag,
    duplicate_of
):

    result = {
        key: ""
        for key in FIELDNAMES
    }

    result.update({

        "RecordID": record_id,

        "Date": datetime.now().isoformat(),

        "SHA256": file_hash,

        "FileName": os.path.basename(filepath),

        "FileSizeMB": size_mb,

        "DuplicateFlag": duplicate_flag,

        "DuplicateOfHash": duplicate_of,

        "IntegrityScore": 0,

        "SuspiciousFlags": "PROBE_FAILED",

        "PipelineStateDetected": "ORIGINAL",

        "Repairable": "Yes",

        "CriticalCorruption": "Yes",

        "FinalDecision": "SEND_TO_REPAIR"

    })

    return result


# ============================================================
# VIDEO ANALYSIS
# ============================================================

def analyze(filepath):

    record_id = str(uuid.uuid4())

    file_hash = sha256_file(filepath)

    file_size_mb = round(
        os.path.getsize(filepath)
        / (1024 * 1024),
        2
    )

    existing_hashes = load_hashes()

    duplicate_flag = (
        "Yes"
        if file_hash in existing_hashes
        else "No"
    )

    duplicate_of = (
        file_hash
        if duplicate_flag == "Yes"
        else ""
    )

    data = run_ffprobe(filepath)

    if not data:

        return minimal(
            record_id,
            filepath,
            file_size_mb,
            file_hash,
            duplicate_flag,
            duplicate_of
        )

    fmt = data.get(
        "format",
        {}
    )

    streams = data.get(
        "streams",
        []
    )

    video = next(
        (
            stream
            for stream in streams
            if stream.get("codec_type") == "video"
        ),
        None
    )

    audio = next(
        (
            stream
            for stream in streams
            if stream.get("codec_type") == "audio"
        ),
        None
    )

    if not video:

        return minimal(
            record_id,
            filepath,
            file_size_mb,
            file_hash,
            duplicate_flag,
            duplicate_of
        )

    # --------------------------------------------------------
    # BASIC VIDEO DATA
    # --------------------------------------------------------

    duration = safe_float(
        fmt.get("duration")
    )

    nb_frames = safe_float(
        video.get("nb_frames", 0)
    )

    width = video.get(
        "width",
        0
    )

    height = video.get(
        "height",
        0
    )

    fps_avg = parse_fps(
        video.get(
            "avg_frame_rate",
            "0/0"
        )
    )

    fps_real = parse_fps(
        video.get(
            "r_frame_rate",
            "0/0"
        )
    )

    is_vfr = (
        "Yes"
        if abs(fps_avg - fps_real) > 0.1
        else "No"
    )

    # --------------------------------------------------------
    # BITRATE
    # --------------------------------------------------------

    bitrate = safe_float(
        video.get("bit_rate")
    )

    if bitrate == 0:

        bitrate = safe_float(
            fmt.get("bit_rate")
        )

    bitrate_kbps = bitrate / 1000

    bitrate_per_pixel = 0

    if (
        width > 0
        and height > 0
        and fps_avg > 0
    ):

        bitrate_per_pixel = (
            bitrate_kbps
            /
            (
                width
                * height
                * fps_avg
            )
        )

    # --------------------------------------------------------
    # SUSPICIOUS CONDITIONS
    # --------------------------------------------------------

    suspicious = []

    integrity = 100

    if bitrate_kbps < 800:

        suspicious.append(
            "ULTRA_LOW_BITRATE"
        )

        integrity -= 10

    if width >= 1920 and bitrate_kbps < 3000:

        suspicious.append(
            "UPSCALE_SUSPECT"
        )

        integrity -= 10

    if is_vfr == "Yes":

        suspicious.append(
            "VFR_DETECTED"
        )

        integrity -= 5

    if (
        duration <= 0
        or width == 0
        or height == 0
    ):

        suspicious.append(
            "STRUCTURE_CORRUPT"
        )

        integrity -= 50

    if bitrate_per_pixel < 0.00005:

        suspicious.append(
            "BITRATE_PIXEL_ANOMALY"
        )

        integrity -= 10

    integrity = max(
        0,
        min(100, integrity)
    )

    # --------------------------------------------------------
    # COMPRESSION ESTIMATE
    # --------------------------------------------------------

    compression_level = (

        "HIGH"
        if bitrate_kbps < 1200

        else
        "MEDIUM"
        if bitrate_kbps < 4000

        else
        "LOW"
    )

    # --------------------------------------------------------
    # SPEED STATE
    # --------------------------------------------------------

    speed_state = (

        "LONG_CONTENT"
        if duration > 2400

        else
        "NORMAL"
    )

    # --------------------------------------------------------
    # INTEGRITY STATE
    # --------------------------------------------------------

    critical = (
        "Yes"
        if integrity < 40
        else "No"
    )

    repairable = (
        "Yes"
        if 40 <= integrity < 70
        else "No"
    )

    # --------------------------------------------------------
    # DECISION
    # --------------------------------------------------------

    if (
        file_size_mb < 10
        and duration < 180
    ):

        decision = "SKIP_ALREADY_OPTIMAL"

    else:

        if critical == "Yes":

            decision = "SEND_TO_REPAIR"

        elif repairable == "Yes":

            decision = "SEND_TO_REPAIR"

        elif duration > 2400:

            decision = "SEND_TO_SPEED"

        elif compression_level == "HIGH":

            decision = "SEND_TO_LIGHT_COMPRESS"

        elif compression_level == "MEDIUM":

            decision = "SEND_TO_COMPRESS"

        else:

            decision = "SEND_TO_COMPRESS"

    if duplicate_flag == "Yes":

        decision = "MANUAL_REVIEW_REQUIRED"

    # --------------------------------------------------------
    # RESULT
    # --------------------------------------------------------

    result = {

        "RecordID": record_id,

        "Date": datetime.now().isoformat(),

        "SHA256": file_hash,

        "FileName": os.path.basename(filepath),

        "FileSizeMB": file_size_mb,

        "DuplicateFlag": duplicate_flag,

        "DuplicateOfHash": duplicate_of,

        "DurationSec": int(duration),

        "NbFrames": int(nb_frames),

        "VideoCodec": video.get(
            "codec_name",
            ""
        ),

        "VideoProfile": video.get(
            "profile",
            ""
        ),

        "VideoLevel": video.get(
            "level",
            ""
        ),

        "Width": width,

        "Height": height,

        "FPS_avg": round(
            fps_avg,
            2
        ),

        "FPS_real": round(
            fps_real,
            2
        ),

        "IsVFR": is_vfr,

        "BitrateKbps": round(
            bitrate_kbps,
            2
        ),

        "BitratePerPixel": round(
            bitrate_per_pixel,
            8
        ),

        "PixelFormat": video.get(
            "pix_fmt",
            ""
        ),

        "FieldOrder": video.get(
            "field_order",
            ""
        ),

        "ColorRange": video.get(
            "color_range",
            ""
        ),

        "ColorPrimaries": video.get(
            "color_primaries",
            ""
        ),

        "ColorTransfer": video.get(
            "color_transfer",
            ""
        ),

        "ColorSpace": video.get(
            "color_space",
            ""
        ),

        "HDRFlag":
            "Yes"
            if video.get("color_transfer")
            in (
                "smpte2084",
                "arib-std-b67"
            )
            else "No",

        "HasAudio":
            "Yes"
            if audio
            else "No",

        "AudioCodec":
            audio.get(
                "codec_name",
                ""
            )
            if audio
            else "",

        "AudioBitrateKbps":
            round(
                safe_float(
                    audio.get("bit_rate")
                ) / 1000,
                2
            )
            if audio
            else 0,

        "AudioChannels":
            audio.get(
                "channels",
                0
            )
            if audio
            else 0,

        "AudioLayout":
            audio.get(
                "channel_layout",
                ""
            )
            if audio
            else "",

        "SampleRate":
            audio.get(
                "sample_rate",
                ""
            )
            if audio
            else "",

        "ContainerFormat":
            fmt.get(
                "format_name",
                ""
            ),

        "FormatBitrateKbps":
            round(
                safe_float(
                    fmt.get("bit_rate")
                ) / 1000,
                2
            ),

        "CreationTime":
            fmt.get(
                "tags",
                {}
            ).get(
                "creation_time",
                ""
            ),

        "EncoderTag":
            fmt.get(
                "tags",
                {}
            ).get(
                "encoder",
                ""
            ),

        "CopyrightTag":
            fmt.get(
                "tags",
                {}
            ).get(
                "copyright",
                ""
            ),

        "HandlerName":
            video.get(
                "tags",
                {}
            ).get(
                "handler_name",
                ""
            ),

        "CompressionLevelEstimate":
            compression_level,

        "SpeedStateEstimate":
            speed_state,

        "UpscaleSuspect":
            "Yes"
            if "UPSCALE_SUSPECT" in suspicious
            else "No",

        "BitrateAnomaly":
            "Yes"
            if "BITRATE_PIXEL_ANOMALY"
            in suspicious
            else "No",

        "IntegrityScore":
            integrity,

        "SuspiciousFlags":
            "|".join(suspicious),

        "PipelineStateDetected":
            "ORIGINAL",

        "Repairable":
            repairable,

        "CriticalCorruption":
            critical,

        "FinalDecision":
            decision
    }

    return result


# ============================================================
# REGISTRY WRITE
# ============================================================

def write_registry(result):

    ensure_csv()

    row = {
        field: result.get(field, "")
        for field in FIELDNAMES
    }

    with open(
        CSV_PATH,
        "a",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=FIELDNAMES,
            delimiter=";",
            extrasaction="ignore",
            lineterminator="\n"
        )

        writer.writerow(row)


# ============================================================
# MAIN
# ============================================================

def main():

    if len(sys.argv) < 2:

        print(
            json.dumps(
                {
                    "status": "INVALID_INPUT",
                    "error": "Video filepath is required"
                },
                ensure_ascii=False
            )
        )

        return 2

    filepath = sys.argv[1]

    if not os.path.isfile(filepath):

        print(
            json.dumps(
                {
                    "status": "INVALID_INPUT",
                    "error": f"File not found: {filepath}"
                },
                ensure_ascii=False
            )
        )

        return 2

    result = None

    result = None

    try:

        ensure_directories()
        ensure_csv()

        result = analyze(filepath)

        write_registry(result)

        metadata = {
            "file": result.get("FileName"),
            "size_mb": result.get("FileSizeMB"),
            "duration_seconds": result.get("DurationSec"),
            "frame_count": result.get("NbFrames"),
            "resolution": {
                "width": result.get("Width"),
                "height": result.get("Height")
            },
            "video_codec": result.get("VideoCodec"),
            "audio_codec": result.get("AudioCodec"),
            "frame_rate": result.get("FPS_avg"),
            "bitrate_kbps": result.get("BitrateKbps"),
            "sha256": result.get("SHA256"),
            "integrity_score": result.get("IntegrityScore"),
            "decision": result.get("FinalDecision")
        }

        output = {
            "status": "OK",
            "worker": "video.analyzer",
            "record_id": result["RecordID"],
            "sha256": result["SHA256"],
            "file": result["FileName"],
            "decision": result["FinalDecision"],
            "integrity": result["IntegrityScore"],
            "metadata": metadata,
            "registry": CSV_PATH
        }

        print(
            json.dumps(
                output,
                ensure_ascii=False
            )
        )

        return 0

    except Exception as error:

        metadata = None
        if isinstance(result, dict):
            metadata = {
                "file": result.get("FileName"),
                "size_mb": result.get("FileSizeMB"),
                "duration_seconds": result.get("DurationSec"),
                "frame_count": result.get("NbFrames"),
                "resolution": {
                    "width": result.get("Width"),
                    "height": result.get("Height")
                },
                "video_codec": result.get("VideoCodec"),
                "audio_codec": result.get("AudioCodec"),
                "frame_rate": result.get("FPS_avg"),
                "bitrate_kbps": result.get("BitrateKbps"),
                "sha256": result.get("SHA256"),
                "integrity_score": result.get("IntegrityScore"),
                "decision": result.get("FinalDecision")
            }

        output = {
            "status": "FAILED",
            "worker": "video.analyzer",
            "error": str(error),
            "metadata": metadata
        }

        print(
            json.dumps(
                output,
                ensure_ascii=False
            )
        )

        return 1


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    sys.exit(
        main()
    )
'@

    $metadatagenerator = @'
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$VideoPath,

    [Parameter(Mandatory = $true)]
    [string]$Subject,

    [Parameter(Mandatory = $true)]
    [string]$Summary,

    [string]$RecordID = "",
    [string]$Language = "",
    [string]$ProfilePath = "",
    [string]$Privacy = "",
    [string]$CategoryId = ""
)

$ErrorActionPreference = "Stop"

$PublisherMetadataRoot = $PSScriptRoot
$PublisherRoot = Split-Path -Parent $PublisherMetadataRoot
$PersonalOS = (Resolve-Path (
    Join-Path $PublisherMetadataRoot "..\..\..\.."
)).Path

$ConfigPath = Join-Path $PersonalOS "SYSTEM\configuration\publish.config.json"
$InspectorPath = Join-Path $PublisherMetadataRoot "video_inspector.py"
$EnginePath = Join-Path $PublisherMetadataRoot "metadata_engine.py"

if (-not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) {
    throw "YOUTUBE_CONFIG_NOT_FOUND: $ConfigPath"
}

$Config = Get-Content -LiteralPath $ConfigPath -Raw |
    ConvertFrom-Json

if (-not $ProfilePath) {
    $ProfilePath = Join-Path $PublisherMetadataRoot "profiles\default.profile.json"
}

function Resolve-OSPath {
    param([Parameter(Mandatory = $true)][string]$RelativePath)

    $Normalized = $RelativePath.Replace("/", "\")
    if ([System.IO.Path]::IsPathRooted($Normalized)) {
        return $Normalized
    }

    return [System.IO.Path]::GetFullPath(
        (Join-Path $PersonalOS $Normalized)
    )
}

$OutputPath = Resolve-OSPath ([string]$Config.paths.metadata)

if (-not $Privacy) {
    $Privacy = [string]$Config.upload.privacyStatus
}
if (-not $CategoryId) {
    $CategoryId = [string]$Config.upload.categoryId
}
if ([string]::IsNullOrWhiteSpace($Language)) {
    $Language = "en"
}

foreach ($RequiredFile in @(
    $VideoPath,
    $InspectorPath,
    $EnginePath,
    $ProfilePath
)) {
    if (-not (Test-Path -LiteralPath $RequiredFile -PathType Leaf)) {
        throw "REQUIRED_FILE_NOT_FOUND: $RequiredFile"
    }
}

$PythonCommand = Get-Command python -ErrorAction SilentlyContinue
if (-not $PythonCommand) {
    throw "PYTHON_NOT_FOUND"
}

$VideoPath = (Resolve-Path -LiteralPath $VideoPath).Path

$InspectionPath = Join-Path ([System.IO.Path]::GetTempPath()) (
    "kaya-inspection-" + [guid]::NewGuid().ToString("N") + ".json"
)

try {
    $InspectionOutput = & $PythonCommand.Source `
        $InspectorPath --video $VideoPath 2>&1

    if ($LASTEXITCODE -ne 0) {
        throw "VIDEO_INSPECTION_FAILED: $($InspectionOutput -join "`n")"
    }

    $InspectionText = $InspectionOutput -join "`n"
    $null = $InspectionText | ConvertFrom-Json

    Set-Content -LiteralPath $InspectionPath `
        -Value $InspectionText -Encoding UTF8

    $EngineArguments = @(
        $EnginePath,
        "--video", $VideoPath,
        "--profile", $ProfilePath,
        "--output", $OutputPath,
        "--subject", $Subject,
        "--summary", $Summary,
        "--inspection", $InspectionPath,
        "--record-id", $RecordID,
        "--language", $Language,
        "--category-id", $CategoryId,
        "--privacy", $Privacy
    )

    $EngineOutput = & $PythonCommand.Source @EngineArguments 2>&1

    if ($LASTEXITCODE -ne 0) {
        throw "METADATA_GENERATION_FAILED: $($EngineOutput -join "`n")"
    }

    $Result = ($EngineOutput -join "`n") | ConvertFrom-Json

    if ($Result.status -ne "SUCCESS") {
        throw "METADATA_ENGINE_RETURNED_UNEXPECTED_STATUS"
    }

    foreach ($MetadataFile in $Result.files) {
        if (-not (Test-Path -LiteralPath $MetadataFile -PathType Leaf)) {
            throw "METADATA_OUTPUT_MISSING: $MetadataFile"
        }

        $null = Get-Content -LiteralPath $MetadataFile -Raw |
            ConvertFrom-Json
    }

    $Result | ConvertTo-Json -Depth 8
}
finally {
    if (Test-Path -LiteralPath $InspectionPath) {
        Remove-Item -LiteralPath $InspectionPath -Force
    }
}
'@

    $metadataengines = @'
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$VideoPath,
    [Parameter(Mandatory = $false)][string]$RecordId,
    [Parameter(Mandatory = $false)][string]$PersonalOSRoot,
    [Parameter(Mandatory = $false)][string]$ConfigPath
)
Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'

function Write-JsonFile {
    param([string]$Path, [object]$Value)
    $parent = Split-Path -Parent $Path
    if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent -Force | Out-Null }
    $json = ConvertTo-Json -InputObject $Value -Depth 12
    $utf8 = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($Path, $json, $utf8)
}
function Get-Sha256 {
    param([string]$Path)
    $sha = [System.Security.Cryptography.SHA256]::Create()
    $stream = [System.IO.File]::OpenRead($Path)
    try { return ([System.BitConverter]::ToString($sha.ComputeHash($stream))).Replace('-', '').ToLowerInvariant() }
    finally { $stream.Dispose(); $sha.Dispose() }
}
function Get-Sequence {
    param([string]$RegistryPath, [string]$Hash, [string]$Id)
    $rows = @()
    if (Test-Path -LiteralPath $RegistryPath) { $rows = @(Import-Csv -LiteralPath $RegistryPath) }
    foreach ($row in $rows) {
        if ($row.sha256 -eq $Hash) { return [int]$row.sequence }
    }
    $max = 0
    foreach ($row in $rows) { $n = 0; if ([int]::TryParse([string]$row.sequence, [ref]$n) -and $n -gt $max) { $max = $n } }
    $next = $max + 1
    $rows += [pscustomobject]@{ record_id = $Id; sequence = $next; sha256 = $Hash; first_seen_utc = (Get-Date).ToUniversalTime().ToString('o') }
    $parent = Split-Path -Parent $RegistryPath
    if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent -Force | Out-Null }
    $rows | Export-Csv -LiteralPath $RegistryPath -NoTypeInformation -Encoding UTF8
    return $next
}
try {
    if (-not (Test-Path -LiteralPath $VideoPath -PathType Leaf)) { throw "VIDEO_NOT_FOUND: $VideoPath" }
    $video = Get-Item -LiteralPath $VideoPath
    if ($video.Length -le 0) { throw "VIDEO_EMPTY: $VideoPath" }

    if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
        if (-not [string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH) -and (Test-Path -LiteralPath $env:NEXUS_CONTEXT_PATH)) {
            $ctx = Get-Content -LiteralPath $env:NEXUS_CONTEXT_PATH -Raw | ConvertFrom-Json
            if ($ctx.PATHS -and $ctx.PATHS.PERSONAL_OS_ROOT) { $PersonalOSRoot = [string]$ctx.PATHS.PERSONAL_OS_ROOT }
            elseif ($ctx.PATHS -and $ctx.PATHS.PERSONAL_OS) { $PersonalOSRoot = [string]$ctx.PATHS.PERSONAL_OS }
        }
    }
    if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) { throw 'PERSONAL_OS_ROOT_REQUIRED: pass -PersonalOSRoot or configure a supported path in NEXUS_CONTEXT_PATH' }
    if ([string]::IsNullOrWhiteSpace($ConfigPath)) { $ConfigPath = Join-Path $PSScriptRoot 'default-metadata.config.json' }
    if (-not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) { throw "METADATA_CONFIG_NOT_FOUND: $ConfigPath" }
    $config = Get-Content -LiteralPath $ConfigPath -Raw | ConvertFrom-Json
    $metadataRoot = Join-Path $PersonalOSRoot ([string]$config.paths.metadata)
    $registryPath = Join-Path $metadataRoot ([string]$config.paths.sequenceRegistry)
    $hash = Get-Sha256 -Path $video.FullName
    if ([string]::IsNullOrWhiteSpace($RecordId)) { $RecordId = $hash.Substring(0, 16) }
    $safeRecordId = ($RecordId -replace '[^A-Za-z0-9._-]', '_')
    if ([string]::IsNullOrWhiteSpace($safeRecordId)) { throw 'INVALID_RECORD_ID' }
    $sequence = Get-Sequence -RegistryPath $registryPath -Hash $hash -Id $safeRecordId
    $number = '{0:D3}' -f $sequence
    $title = ([string]$config.defaults.titleTemplate).Replace('{number}', $number)
    $maxTitle = [int]$config.validation.maxTitleLength
    if ($title.Length -gt $maxTitle) { $title = $title.Substring(0, $maxTitle).Trim() }
    $description = [string]$config.defaults.description
    $tags = @($config.defaults.tags)
    $language = [string]$config.defaults.language
    $now = (Get-Date).ToUniversalTime().ToString('o')
    $recordRoot = Join-Path $metadataRoot $safeRecordId
    if (-not (Test-Path -LiteralPath $recordRoot)) { New-Item -ItemType Directory -Path $recordRoot -Force | Out-Null }
    $outputs = @()
    $allValid = $true
    foreach ($platform in @($config.platforms)) {
        $platformName = ([string]$platform).ToLowerInvariant()
        $validation = [ordered]@{
            fileExists = $true
            fileNonEmpty = ($video.Length -gt 0)
            titlePresent = (-not [string]::IsNullOrWhiteSpace($title))
            titleWithinLimit = ($title.Length -le $maxTitle)
            descriptionPresent = (-not [string]::IsNullOrWhiteSpace($description))
            tagsPresent = ($tags.Count -gt 0)
            sha256Present = (-not [string]::IsNullOrWhiteSpace($hash))
        }
        foreach ($v in $validation.Values) { if (-not [bool]$v) { $allValid = $false } }
        $metadata = [ordered]@{
            schemaVersion = '1.0'
            generator = 'KAYA.DefaultMetadataEngine'
            generatorVersion = [string]$config.version
            recordId = $safeRecordId
            fileName = $video.Name
            filePath = $video.FullName
            sha256 = $hash
            sequence = $sequence
            platform = $platformName
            title = $title
            description = $description
            tags = $tags
            language = $language
            generatedAtUtc = $now
            validation = $validation
        }
        if ($platformName -eq 'youtube') {
            $metadata['privacyStatus'] = [string]$config.defaults.youtubePrivacyStatus
            $metadata['categoryId'] = [string]$config.defaults.youtubeCategoryId
        }
        $outputPath = Join-Path $recordRoot ($platformName + '.json')
        Write-JsonFile -Path $outputPath -Value $metadata
        $outputs += $outputPath
    }
    $result = [ordered]@{
        schemaVersion = '1.0'
        executionState = 'COMPLETED'
        status = $(if ($allValid) { 'READY' } else { 'NEEDS_REVIEW' })
        result = $(if ($allValid) { 'default_metadata_generated' } else { 'metadata_validation_failed' })
        recordId = $safeRecordId
        sequence = $sequence
        sha256 = $hash
        outputs = $outputs
        generatedAtUtc = $now
    }
    Write-JsonFile -Path (Join-Path $recordRoot 'generation.result.json') -Value $result
    ConvertTo-Json -InputObject $result -Depth 8
    if (-not $allValid) { exit 2 }
    exit 0
}
catch {
    $failure = [ordered]@{ schemaVersion = '1.0'; executionState = 'COMPLETED'; status = 'FAILED'; result = 'default_metadata_generation_failed'; error = $_.Exception.Message; generatedAtUtc = (Get-Date).ToUniversalTime().ToString('o') }
    ConvertTo-Json -InputObject $failure -Depth 5 | Write-Output
    exit 1
}
'@

    $metadata.integration = @'
# Dot-source this file from video.publish.ps1:
# . (Join-Path $PSScriptRoot 'default_metadata.integration.ps1')
#
# Call this only when the publisher cannot find usable metadata for the selected platform.
# This helper generates metadata; it DOES NOT upload videos or alter processing stages.

Set-StrictMode -Version 2.0

function Get-KayaSha256 {
    [CmdletBinding()]
    param([Parameter(Mandatory=$true)][string]$Path)
    $sha = [System.Security.Cryptography.SHA256]::Create()
    $stream = [System.IO.File]::OpenRead($Path)
    try {
        return ([System.BitConverter]::ToString($sha.ComputeHash($stream))).Replace('-', '').ToLowerInvariant()
    }
    finally {
        $stream.Dispose()
        $sha.Dispose()
    }
}

function Get-OrCreate-KayaPlatformMetadata {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory=$true)][string]$VideoPath,
        [Parameter(Mandatory=$false)][string]$RecordId,
        [Parameter(Mandatory=$true)][string]$PersonalOSRoot,
        [Parameter(Mandatory=$true)][ValidateSet('youtube','facebook')][string]$Platform,
        [Parameter(Mandatory=$false)][string]$GeneratorPath,
        [Parameter(Mandatory=$false)][string]$ConfigPath
    )

    $ErrorActionPreference = 'Stop'
    try {
        if (-not (Test-Path -LiteralPath $VideoPath -PathType Leaf)) {
            throw "VIDEO_NOT_FOUND"
        }
        if ([string]::IsNullOrWhiteSpace($GeneratorPath)) {
            $GeneratorPath = Join-Path $PSScriptRoot 'default_metadata_engine.ps1'
        }
        if ([string]::IsNullOrWhiteSpace($ConfigPath)) {
            $ConfigPath = Join-Path $PSScriptRoot 'default-metadata.config.json'
        }
        if (-not (Test-Path -LiteralPath $GeneratorPath -PathType Leaf)) {
            throw "DEFAULT_METADATA_ENGINE_NOT_FOUND: $GeneratorPath"
        }
        if (-not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) {
            throw "DEFAULT_METADATA_CONFIG_NOT_FOUND: $ConfigPath"
        }

        $engineArgs = @(
            '-NoProfile',
            '-NonInteractive',
            '-ExecutionPolicy', 'Bypass',
            '-File', $GeneratorPath,
            '-VideoPath', $VideoPath,
            '-PersonalOSRoot', $PersonalOSRoot,
            '-ConfigPath', $ConfigPath
        )
        if (-not [string]::IsNullOrWhiteSpace($RecordId)) {
            $engineArgs += @('-RecordId', $RecordId)
        }

        # Use a child PowerShell process: the generator uses exit codes, which must
        # not terminate the publisher's own PowerShell process.
        $engineOutput = @(& powershell.exe @engineArgs 2>&1 | ForEach-Object { [string]$_ })
        $engineExitCode = $LASTEXITCODE
        if ($engineExitCode -ne 0) {
            return [pscustomobject]@{
                Status = 'FAILED'
                Result = 'metadata_generation_failed'
                Error = ($engineOutput -join [Environment]::NewLine)
                Metadata = $null
                MetadataPath = $null
            }
        }

        $video = Get-Item -LiteralPath $VideoPath
        $hash = Get-KayaSha256 -Path $video.FullName
        if ([string]::IsNullOrWhiteSpace($RecordId)) {
            $RecordId = $hash.Substring(0,16)
        }
        $safeRecordId = ($RecordId -replace '[^A-Za-z0-9._-]', '_')
        $metadataRoot = Join-Path $PersonalOSRoot 'DATA\media\metadata'
        # Honor the configured metadata root rather than hardcoding the default.
        $config = Get-Content -LiteralPath $ConfigPath -Raw | ConvertFrom-Json
        $metadataRoot = Join-Path $PersonalOSRoot ([string]$config.paths.metadata)
        $metadataPath = Join-Path (Join-Path $metadataRoot $safeRecordId) ($Platform.ToLowerInvariant() + '.json')

        if (-not (Test-Path -LiteralPath $metadataPath -PathType Leaf)) {
            throw "GENERATED_METADATA_NOT_FOUND: $metadataPath"
        }
        $metadata = Get-Content -LiteralPath $metadataPath -Raw | ConvertFrom-Json

        if ([string]$metadata.platform -ne $Platform.ToLowerInvariant()) { throw 'GENERATED_PLATFORM_MISMATCH' }
        if ([string]$metadata.fileName -ne $video.Name) { throw 'GENERATED_FILENAME_MISMATCH' }
        if ([string]$metadata.sha256 -ne $hash) { throw 'GENERATED_HASH_MISMATCH' }
        if ([string]::IsNullOrWhiteSpace([string]$metadata.title)) { throw 'GENERATED_TITLE_EMPTY' }
        if ([string]::IsNullOrWhiteSpace([string]$metadata.description)) { throw 'GENERATED_DESCRIPTION_EMPTY' }
        if (@($metadata.tags).Count -lt 1) { throw 'GENERATED_TAGS_EMPTY' }
        if ($Platform -eq 'youtube' -and [string]$metadata.title.Length -gt 100) { throw 'YOUTUBE_TITLE_TOO_LONG' }

        return [pscustomobject]@{
            Status = 'READY'
            Result = 'default_metadata_generated'
            Error = $null
            Metadata = $metadata
            MetadataPath = $metadataPath
        }
    }
    catch {
        return [pscustomobject]@{
            Status = 'FAILED'
            Result = 'metadata_generation_failed'
            Error = $_.Exception.Message
            Metadata = $null
            MetadataPath = $null
        }
    }
}
'@

    $videoanalyzer = @'
# ============================================================
# KAYA PERSONAL OS — VIDEO ANALYZER WORKER
# ============================================================

[CmdletBinding()]
param (
    [string]$InputPath      = "",
    [string]$PythonAnalyzer = "",
    [int]$MaxFiles          = 15,
    [string]$PersonalOSRoot = ""
)

# ============================================================
# CONSTITUTION
# ============================================================

$ErrorActionPreference = "Stop"

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues['Out-File:Encoding'] = 'utf8'

# ------------------------------------------------------------
# Resolve Constitution Root
# ------------------------------------------------------------

if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {

    if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {

        throw "NEXUS_CONTEXT_PATH is not configured."
    }

    if (-not (Test-Path -LiteralPath $env:NEXUS_CONTEXT_PATH -PathType Leaf)) {

        throw "NEXUS context file not found: $env:NEXUS_CONTEXT_PATH"
    }

    $Context = Get-Content `
        -LiteralPath $env:NEXUS_CONTEXT_PATH `
        -Raw `
        -Encoding UTF8 |
        ConvertFrom-Json

    # --------------------------------------------------------
    # Root must come from Nexus context.
    # No C:\KAYA or other installation path is allowed here.
    # --------------------------------------------------------

    $Root = $null

    if ($Context.PATHS -and $Context.PATHS.ROOT) {
        $Root = [string]$Context.PATHS.ROOT
    }
    elseif ($Context.ROOT) {
        $Root = [string]$Context.ROOT
    }
    elseif ($Context.root) {
        $Root = [string]$Context.root
    }

    if ([string]::IsNullOrWhiteSpace($Root)) {

        throw `
            "KAYA root could not be resolved from Nexus context."
    }

    $PersonalOSRoot = Join-Path `
        $Root `
        "ENTITY\PROFILE\PERSONAL-OS"
}

# ------------------------------------------------------------
# Constitution
# ------------------------------------------------------------

$ConstitutionRoot = Join-Path `
    $PersonalOSRoot `
    "SYSTEM\constitution"

$WorkerRuntime = Join-Path `
    $ConstitutionRoot `
    "worker.runtime.ps1"

if (-not (Test-Path -LiteralPath $WorkerRuntime -PathType Leaf)) {

    throw `
        "Worker constitution runtime not found: $WorkerRuntime"
}

. $WorkerRuntime

# ============================================================
# WORKER IDENTITY
# ============================================================

$WorkerId = "video.analyzer"

function Get-AnalyzerProperty {
    param([AllowNull()][object]$Object, [Parameter(Mandatory=$true)][string]$Name)
    if ($null -eq $Object) { return $null }
    $Property = $Object.PSObject.Properties[$Name]
    if ($null -ne $Property) { return $Property.Value }
    return $null
}

# ============================================================
# INITIALIZE COMMON WORKER RUNTIME
# ============================================================

$Worker = Initialize-Worker `
    -Worker $WorkerId `
    -PersonalOSRoot $PersonalOSRoot

# ============================================================
# RESOLVE WORKER PATHS
# ============================================================

$Paths = Resolve-WorkerPaths `
    -Worker $WorkerId `
    -PersonalOSRoot $PersonalOSRoot

# ============================================================
# MEDIA PATHS
# ============================================================

$WorkspaceRoot = Join-Path `
    $PersonalOSRoot `
    "WORKSPACES\media"

$DefaultInput = Join-Path `
    $WorkspaceRoot `
    "input"

$DataRoot = Join-Path `
    $PersonalOSRoot `
    "DATA\media"

$RegistryRoot = Join-Path `
    $DataRoot `
    "registry"

$SignalRoot = Join-Path `
    $DataRoot `
    "signals"

# ------------------------------------------------------------
# Resolve input
# ------------------------------------------------------------

if ([string]::IsNullOrWhiteSpace($InputPath)) {

    $InputPath = $DefaultInput
}

# ------------------------------------------------------------
# Resolve analyzer
# ------------------------------------------------------------

if ([string]::IsNullOrWhiteSpace($PythonAnalyzer)) {

    $PythonAnalyzer = Join-Path `
        $PersonalOSRoot `
        "SERVICES\media\workers\analyzer.video.py"
}

$SignalPath = Join-Path `
    $SignalRoot `
    "video_analyzer.done"

# ============================================================
# DIRECTORIES
# ============================================================

$Directories = @(
    $WorkspaceRoot
    $InputPath
    $DataRoot
    $RegistryRoot
    $SignalRoot
)

foreach ($Directory in $Directories) {

    if (-not (Test-Path -LiteralPath $Directory)) {

        New-Item `
            -ItemType Directory `
            -Path $Directory `
            -Force |
            Out-Null
    }
}

# ============================================================
# START
# ============================================================

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Video Analyzer started."

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Input: $InputPath"

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Analyzer: $PythonAnalyzer"

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "MaxFiles: $MaxFiles"

# ============================================================
# VALIDATION
# ============================================================

try {

    if (-not (
        Test-Path `
            -LiteralPath $InputPath `
            -PathType Container
    )) {

        throw `
            "Input workspace does not exist: $InputPath"
    }

    if (-not (
        Test-Path `
            -LiteralPath $PythonAnalyzer `
            -PathType Leaf
    )) {

        throw `
            "Python analyzer not found: $PythonAnalyzer"
    }

}
catch {

    $Message = $_.Exception.Message

    Write-WorkerError `
        -Worker $WorkerId `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $WorkerId `
        -SignalPath $SignalPath `
        -ErrorMessage $Message

    exit 1
}

# ============================================================
# VIDEO FILE POLICY
# ============================================================

$VideoExtensions = @(
    ".mp4"
    ".mov" ".avi" ".webm" ".flv" ".wmv" ".3gp" ".3gpp"
    ".3g2" ".m4v" ".ts" ".mts" ".m2ts" ".m2v" ".mpeg"
    ".mpg"  ".vob" ".ogv" ".drc" ".f4v" ".rm" ".rmvb"
    ".asf" ".divx" ".mxf" ".nut" ".dv" ".dif" ".h264"
    ".mkv"".h265" ".hevc" ".vp9" ".av1" ".yuv" ".roq"
)

# ------------------------------------------------------------
# Sidecar / source-code exclusions
# ------------------------------------------------------------

$ExcludedExtensions = @(
    ".txt"
    ".json"  ".csv" ".xml" ".log" ".md" ".yaml" ".yml"
    ".ps1" ".psm1" ".py" ".js" ".ts" ".tsx" ".d.ts"
)

# ------------------------------------------------------------
# File eligibility
# ------------------------------------------------------------

function Test-VideoFile {

    param (
        [Parameter(Mandatory)]
        [System.IO.FileInfo]$File
    )

    $Extension = $File.Extension.ToLowerInvariant()
    $Name      = $File.Name.ToLowerInvariant()

    # --------------------------------------------------------
    # Explicitly reject TypeScript declaration sidecars.
    # --------------------------------------------------------

    if ($Name.EndsWith(".d.ts")) {

        return $false
    }

    # --------------------------------------------------------
    # Explicit text/source extensions are never media.
    # --------------------------------------------------------

    if ($ExcludedExtensions -contains $Extension) {

        return $false
    }

    # --------------------------------------------------------
    # Only known media extensions pass.
    # --------------------------------------------------------

    if ($VideoExtensions -contains $Extension) {

        return $true
    }

    return $false
}

# ============================================================
# LOAD VIDEO FILES
# ============================================================

$Files = @(
    Get-ChildItem `
        -LiteralPath $InputPath `
        -File `
        -ErrorAction Stop |
    Where-Object {
        Test-VideoFile -File $_
    } |
    Sort-Object LastWriteTime |
    Select-Object -First $MaxFiles
)

if ($Files.Count -eq 0) {

    Write-WorkerLog `
        -Worker $WorkerId `
        -Message "No eligible video files available for analysis."

    Complete-Worker `
        -Worker $WorkerId `
        -SignalPath $SignalPath `
        -ExecutionState "COMPLETED" `
        -Result "EMPTY" `
        -Processed 0 `
        -Success 0 `
        -Failed 0 `
        -Extra @{
            input = $InputPath
            registry = (Join-Path $RegistryRoot "video.registry.csv")
            records = @()
        }

    exit 0
}

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Video files selected: $($Files.Count)"

# ============================================================
# ANALYSIS
# ============================================================

$Processed = 0
$Success   = 0
$Failed    = 0
$StageRecords = New-Object System.Collections.ArrayList

foreach ($File in $Files) {

    $Processed++

    $FileName = $File.Name
    $FullPath = $File.FullName

    Write-WorkerLog `
        -Worker $WorkerId `
        -Message "Analyzing video: $FileName"

    try {

        # ----------------------------------------------------
        # Execute Python analyzer
        # ----------------------------------------------------

        $PreviousPersonalOSRoot = $env:KAYA_PERSONAL_OS_ROOT
        $env:KAYA_PERSONAL_OS_ROOT = $PersonalOSRoot
        try {
            $Output = & python `
                $PythonAnalyzer `
                $FullPath `
                2>&1
        }
        finally {
            if ([string]::IsNullOrWhiteSpace($PreviousPersonalOSRoot)) {
                Remove-Item Env:\KAYA_PERSONAL_OS_ROOT -ErrorAction SilentlyContinue
            }
            else {
                $env:KAYA_PERSONAL_OS_ROOT = $PreviousPersonalOSRoot
            }
        }

        $ExitCode = $LASTEXITCODE
        $OutputLines = @($Output | ForEach-Object { [string]$_ })
        $OutputText = $OutputLines -join "`n"

        if ([string]::IsNullOrWhiteSpace($OutputText)) {
            throw "ANALYZER_OUTPUT_EMPTY: exit_code=$ExitCode"
        }

        # Python may emit harmless runtime diagnostics on stderr. Parse only
        # the JSON object line emitted by the analyzer, not mixed console text.
        $JsonLine = $OutputLines |
            Where-Object {
                $line = $_.Trim()
                $line.StartsWith("{") -and $line.EndsWith("}")
            } |
            Select-Object -Last 1

        if ([string]::IsNullOrWhiteSpace([string]$JsonLine)) {
            throw "ANALYZER_OUTPUT_INVALID_JSON: exit_code=$ExitCode; output=$OutputText"
        }

        try {
            $AnalyzerPayload = $JsonLine | ConvertFrom-Json -ErrorAction Stop
        }
        catch {
            throw "ANALYZER_OUTPUT_INVALID_JSON: exit_code=$ExitCode; $($_.Exception.Message); output=$OutputText"
        }

        $Metadata = Get-AnalyzerProperty -Object $AnalyzerPayload -Name "metadata"
        $AnalyzerError = Get-AnalyzerProperty -Object $AnalyzerPayload -Name "error"
        $AnalyzerStatus = [string](Get-AnalyzerProperty -Object $AnalyzerPayload -Name "status")

        if ($ExitCode -ne 0 -or $AnalyzerStatus -ne "OK") {
            if ([string]::IsNullOrWhiteSpace([string]$AnalyzerError)) {
                $AnalyzerError = "ANALYZER_FAILED: exit_code=$ExitCode; status=$AnalyzerStatus"
            }
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $FullPath; destination = $null
                outcome = "FAILED"; error = [string]$AnalyzerError
                record_id = Get-AnalyzerProperty -Object $AnalyzerPayload -Name "record_id"
                metadata = $Metadata
                operation = @{ decision = Get-AnalyzerProperty -Object $Metadata -Name "decision" }
            })
            throw [string]$AnalyzerError
        }

        # ----------------------------------------------------
        # SAVE ANALYSIS RESULT
        # ----------------------------------------------------

        [void]$StageRecords.Add([ordered]@{
            file = $FileName; source = $FullPath; destination = $null
            outcome = "SUCCESS"; error = $null
            record_id = Get-AnalyzerProperty -Object $AnalyzerPayload -Name "record_id"
            metadata = $Metadata
            operation = @{
                decision = Get-AnalyzerProperty -Object $AnalyzerPayload -Name "decision"
                integrity_score = Get-AnalyzerProperty -Object $AnalyzerPayload -Name "integrity"
            }
        })

        Write-WorkerLog -Worker $WorkerId -Message "Analysis completed: $FileName"
        $Success++
    }
    catch {

        $Message = $_.Exception.Message
        $ExistingRecord = @($StageRecords | Where-Object { $_.file -eq $FileName }) | Select-Object -Last 1
        if ($null -eq $ExistingRecord) {
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $FullPath; destination = $null
                outcome = "FAILED"; error = $Message; record_id = $null
                metadata = $null; operation = @{}
            })
        }
        elseif ($ExistingRecord.outcome -ne "FAILED") {
            $ExistingRecord.outcome = "FAILED"
            $ExistingRecord.error = $Message
        }

        Write-WorkerIntervention `
            -Worker $WorkerId `
            -Message `
            "Analysis requires intervention for $FileName | $Message"

        $Failed++
    }
}

# ============================================================
# BUSINESS RESULT
# ============================================================

$Result = "SUCCESS"

if ($Failed -gt 0 -and $Success -eq 0) {

    $Result = "FAILED"
}
elseif ($Failed -gt 0) {

    $Result = "PARTIAL"
}

# ============================================================
# EXECUTION RESULT
# ============================================================

Complete-Worker `
    -Worker $WorkerId `
    -SignalPath $SignalPath `
    -ExecutionState "COMPLETED" `
    -Result $Result `
    -Processed $Processed `
    -Success $Success `
    -Failed $Failed `
    -Extra @{
        paths = @{
            input    = $InputPath
            registry = (Join-Path $RegistryRoot "video.registry.csv")
            signal   = $SignalPath
        }
        records = @($StageRecords.ToArray())
    }

# ============================================================
# FINAL LOG
# ============================================================

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Processed: $Processed"

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Success: $Success"

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Failed: $Failed"

Write-WorkerLog `
    -Worker $WorkerId `
    -Message "Execution completed. Result=$Result"

# ============================================================
# PROCESS EXIT
# ============================================================

exit 0
'@

    $Pvideoaudit = @'
# =====================================================
# KAYA PERSONAL OS - VIDEO FINAL AUDIT
# Common Worker Runtime Architecture
# =====================================================

[CmdletBinding()]

param (
    [string]$PersonalOSRoot = ""
)


# =====================================================
# RESOLVE SCRIPT / PERSONAL-OS ROOT
# =====================================================

$ScriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

if ([string]::IsNullOrWhiteSpace($ScriptRoot)) {
    $ScriptRoot = (Get-Location).Path
}

if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {

    $PersonalOSRoot = $ScriptRoot

    for ($i = 0; $i -lt 3; $i++) {
        $PersonalOSRoot = Split-Path -Parent $PersonalOSRoot
    }
}

$PersonalOSRoot = [System.IO.Path]::GetFullPath(
    $PersonalOSRoot
)

# =====================================================
# COMMON WORKER RUNTIME
# =====================================================

$CommonRuntime = Join-Path `
    $PersonalOSRoot `
    "SYSTEM\constitution\worker.runtime.ps1"

if (-not (Test-Path -LiteralPath $CommonRuntime -PathType Leaf)) {
    throw "COMMON_RUNTIME_NOT_FOUND: $CommonRuntime"
}

. $CommonRuntime


# =====================================================
# NEXUS CONTEXT
# =====================================================

$ContextPath = $env:NEXUS_CONTEXT_PATH

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw "NEXUS_CONTEXT_PATH_MISSING"
}

if (-not (Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    throw "NEXUS_CONTEXT_NOT_FOUND: $ContextPath"
}

$Context = Resolve-NexusContext `
    -ContextPath $ContextPath

$KayaRoot = Resolve-KayaRoot `
    -Context $Context

if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
    $PersonalOSRoot = Resolve-PersonalOSRoot `
        -Context $Context `
        -KayaRoot $KayaRoot
}

$PersonalOSRoot = [System.IO.Path]::GetFullPath(
    $PersonalOSRoot
)

# =====================================================
# WORKER RUNTIME
# =====================================================

$Worker = Initialize-WorkerRuntime `
    -Worker "video.audit" `
    -Service "media" `
    -Stage "audit" `
    -ContextPath $ContextPath `
    -PersonalOSRoot $PersonalOSRoot

Ensure-WorkerDirectories `
    -Worker $Worker

$Paths = $Worker.Paths

# =====================================================
# STANDARD PATHS
# =====================================================

$RegistryCSV = Join-Path `
    $Paths.MediaRegistry `
    "video.registry.csv"

$CompressCSV = Join-Path `
    $Paths.MediaRegistry `
    "video.compress.registry.csv"

$RepairCSV = Join-Path `
    $Paths.MediaRegistry `
    "video.repair.registry.csv"

$SpeedCSV = Join-Path `
    $Paths.MediaRegistry `
    "video.speed.registry.csv"

$RetryQueue = Join-Path `
    $Paths.MediaMeta `
    "video.audit.retry.jsonl"

$CursorFile = Join-Path `
    $Paths.MediaMeta `
    "video.audit.cursor.json"

$StateFile = Join-Path `
    $Paths.MediaMeta `
    "video.audit.state.json"

$SignalPath = Join-Path `
    $Paths.MediaSignals `
    "video_audit.done"

# =====================================================
# WORKER-SPECIFIC LOGGING
#
# Runtime owns the actual log destinations.
# These wrappers only preserve semantic meaning.
# =====================================================

function Write-AuditInfo {

    param(
        [string]$Message
    )

    Write-WorkerLog `
        -Worker $Worker `
        -Level "INFO" `
        -Message $Message
}

function Write-AuditSuccess {

    param(
        [string]$Message
    )

    Write-WorkerLog `
        -Worker $Worker `
        -Level "SUCCESS" `
        -Message $Message
}

function Write-AuditError {

    param(
        [string]$Message
    )

    Write-WorkerError `
        -Worker $Worker `
        -Message $Message
}

function Write-AuditIntervention {

    param(
        [string]$Message
    )

    Write-WorkerIntervention `
        -Worker $Worker `
        -Message $Message
}

# =====================================================
# RETRY QUEUE
# =====================================================

function Push-RetryQueue {
    param(
        [string]$RecordID,
        [string]$FilePath,
        [string]$NextStage,
        [string]$Reason
    )

    try {
        if ([string]::IsNullOrWhiteSpace($RecordID)) {
            throw "RETRY_RECORD_ID_REQUIRED"
        }

        $row = [ordered]@{
            schema_version = "1.0.0"
            record_type = "MEDIA_AUDIT_RETRY"
            retry_id = ([guid]::NewGuid()).ToString()
            record_id = $RecordID
            execution_id = [string]$Worker.ExecutionId
            parent_execution_id = [string]$Worker.ParentExecutionId
            command_id = [string]$Worker.CommandId
            file_path = $FilePath
            next_stage = $NextStage
            reason = $Reason
            queued_at = [datetime]::UtcNow.ToString("o")
            retry_state = "PENDING"
        }

        Write-WorkerJsonlRecord -Path $RetryQueue -Record $row
        Write-AuditInfo "RETRY QUEUED -> $RecordID -> $NextStage ($Reason)"
    }
    catch {
        Write-AuditError "RETRY QUEUE ERROR -> $RecordID -> $($_.Exception.Message)"
    }
}

# =====================================================
# CURSOR
# =====================================================

function Get-Cursor {

    if (-not (Test-Path -LiteralPath $CursorFile)) {

        Write-WorkerJson `
            -Path $CursorFile `
            -Data @{
                cursor = 0
            }

        return 0
    }

    try {

        $raw = Read-WorkerJson `
            -Path $CursorFile

        if ($null -ne $raw.cursor) {
            return [int]$raw.cursor
        }

        return 0
    }
    catch {

        Write-AuditError `
            "Invalid cursor. Resetting to 0."

        Write-WorkerJson `
            -Path $CursorFile `
            -Data @{
                cursor = 0
            }

        return 0
    }
}

function Set-Cursor {

    param(
        [int]$Value
    )

    Write-WorkerJson `
        -Path $CursorFile `
        -Data @{
            cursor = $Value
        }
}

# =====================================================
# STATE
# =====================================================

function Load-State {

    if (-not (Test-Path -LiteralPath $StateFile)) {

        return @{
            Cursor = 0
            Items  = @{}
        }
    }

    try {

        $raw = Read-WorkerJson `
            -Path $StateFile

        $items = @{}

        if ($raw.Items) {

            foreach ($property in $raw.Items.PSObject.Properties) {

                $items[$property.Name] = @{
                    Status = [string]$property.Value.Status
                    Retry  = [int]$property.Value.Retry
                }
            }
        }

        return @{
            Cursor = [int]$raw.Cursor
            Items  = $items
        }
    }
    catch {

        Write-AuditError `
            "State file invalid. Reinitializing state."

        return @{
            Cursor = 0
            Items  = @{}
        }
    }
}

function Save-State {

    param(
        [hashtable]$State
    )

    try {

        Write-WorkerJson `
            -Path $StateFile `
            -Data @{
                Cursor = $State.Cursor
                Items  = $State.Items
            }
    }
    catch {

        Write-AuditError `
            "STATE SAVE ERROR -> $($_.Exception.Message)"
    }
}

function Get-StateItem {

    param(
        [hashtable]$State,
        [string]$RecordID
    )

    if ($State.Items.ContainsKey($RecordID)) {
        return $State.Items[$RecordID]
    }

    return $null
}

function Set-StateItem {

    param(
        [hashtable]$State,
        [string]$RecordID,
        [string]$Status,
        [int]$Retry = 0
    )

    $State.Items[$RecordID] = @{
        Status = $Status
        Retry  = $Retry
    }

    $State.Cursor = Get-Cursor

    Save-State $State
}

# =====================================================
# SMART CSV IMPORT
# =====================================================

function Import-SmartCsv {
    param(
        [string]$Path,
        [string[]]$Headers = @()
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        return @()
    }

    try {
        $FirstLine = Get-Content -LiteralPath $Path -First 1 -ErrorAction Stop
        if ([string]::IsNullOrWhiteSpace($FirstLine)) {
            return @()
        }

        $Delimiters = @(";", ",", "|", "`t")
        $BestDelimiter = ","
        $MaxCount = -1
        foreach ($Delimiter in $Delimiters) {
            $Count = ([regex]::Matches($FirstLine, [regex]::Escape($Delimiter))).Count
            if ($Count -gt $MaxCount) {
                $MaxCount = $Count
                $BestDelimiter = $Delimiter
            }
        }

        $HasHeader = $FirstLine -match '(?i)^\"?RecordID\"?([;,]|$)'
        if ($Headers.Count -gt 0 -and -not $HasHeader) {
            return @(
                Import-Csv -LiteralPath $Path -Delimiter $BestDelimiter -Header $Headers -ErrorAction Stop
            )
        }

        return @(
            Import-Csv -LiteralPath $Path -Delimiter $BestDelimiter -ErrorAction Stop
        )
    }
    catch {
        Write-AuditError "CSV IMPORT ERROR -> $Path -> $($_.Exception.Message)"
        return @()
    }
}

# =====================================================
# REGISTRY ROUTING
# =====================================================

function Resolve-Registry {

    param(
        [string]$Decision
    )

    switch ($Decision) {

        "SEND_TO_REPAIR" {
            return $RepairCSV
        }

        "SEND_TO_SPEED" {
            return $SpeedCSV
        }

        "SEND_TO_LIGHT_COMPRESS" {
            return $CompressCSV
        }

        "SEND_TO_COMPRESS" {
            return $CompressCSV
        }

        default {
            return $CompressCSV
        }
    }
}

# =====================================================
# LOAD WORKER REGISTRIES
# =====================================================

$compressIndex = @{}
$repairIndex   = @{}
$speedIndex    = @{}

$CompressHeaders = @(
    "RecordID","CompressID","Date","FileName","FullPath","SHA256",
    "SizeMB","Duration","NbFrames","FPS","VideoCodec","AudioCodec",
    "Bitrate","Width","Height","RatioPercent","DurationLossPercent","IntegrityCheck",
    "Valid","Status","Note"
)
$SpeedHeaders = @(
    "RecordID","SpeedID","SpeedDate","FileName","FullPath","SHA256",
    "SizeMB","Duration","Bitrate","Width","Height","RatioPercent",
    "IntegrityCheck","Status"
)

foreach ($row in (Import-SmartCsv -Path $CompressCSV -Headers $CompressHeaders)) {

    if ([string]::IsNullOrWhiteSpace($row.RecordID)) {
        continue
    }

    $compressIndex[$row.RecordID] = $row
}

foreach ($row in (Import-SmartCsv -Path $RepairCSV)) {

    if ([string]::IsNullOrWhiteSpace($row.RecordID)) {
        continue
    }

    $repairIndex[$row.RecordID] = $row
}

foreach ($row in (Import-SmartCsv -Path $SpeedCSV -Headers $SpeedHeaders)) {

    if ([string]::IsNullOrWhiteSpace($row.RecordID)) {
        continue
    }

    $speedIndex[$row.RecordID] = $row
}

# =====================================================
# WORKER LOOKUP
# =====================================================

function Get-WorkerRow {
    param([string]$ID)

    $Candidates = @()
    if ($compressIndex.ContainsKey($ID)) { $Candidates += $compressIndex[$ID] }
    if ($repairIndex.ContainsKey($ID))   { $Candidates += $repairIndex[$ID] }
    if ($speedIndex.ContainsKey($ID))    { $Candidates += $speedIndex[$ID] }

    if ($Candidates.Count -eq 0) {
        return $null
    }

    $Best = $null
    $BestTime = [datetime]::MinValue
    foreach ($Candidate in $Candidates) {
        $DateText = ""
        foreach ($DateField in @("Date", "RepairDate", "SpeedDate")) {
            if ($Candidate.PSObject.Properties[$DateField] -and
                -not [string]::IsNullOrWhiteSpace([string]$Candidate.$DateField)) {
                $DateText = [string]$Candidate.$DateField
                break
            }
        }

        $ParsedDate = [datetime]::MinValue
        if ([datetime]::TryParse($DateText, [ref]$ParsedDate)) {
            if ($null -eq $Best -or $ParsedDate -ge $BestTime) {
                $Best = $Candidate
                $BestTime = $ParsedDate
            }
        }
        elseif ($null -eq $Best) {
            $Best = $Candidate
        }
    }

    if ($null -ne $Best) {
        $Aliases = @{
            Duration = "OutputDuration"
            Bitrate = "OutputBitrate"
            SHA256 = "OutputSHA256"
            SizeMB = "OutputSizeMB"
            RatioPercent = "Ratio"
        }
        foreach ($Target in $Aliases.Keys) {
            if (-not $Best.PSObject.Properties[$Target]) {
                $Source = $Aliases[$Target]
                if ($Best.PSObject.Properties[$Source]) {
                    $Best | Add-Member -NotePropertyName $Target -NotePropertyValue $Best.$Source -Force
                }
            }
        }
    }

    return $Best
}

# FILE STABILITY
# =====================================================

function Test-Stable {

    param(
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path)) {
        return $false
    }

    try {

        $s1 = (Get-Item -LiteralPath $Path).Length

        Start-Sleep -Seconds 2

        if (-not (Test-Path -LiteralPath $Path)) {
            return $false
        }

        $s2 = (Get-Item -LiteralPath $Path).Length

        return ($s1 -eq $s2)
    }
    catch {

        return $false
    }
}

# =====================================================
# NUMERIC PARSER
# =====================================================

function Convert-ToDouble {

    param(
        $Value
    )

    if ($null -eq $Value) {
        return 0
    }

    $text = ([string]$Value).Trim()

    if ([string]::IsNullOrWhiteSpace($text)) {
        return 0
    }

    $text = $text -replace ",", "."

    $number = 0.0

    if (
        [double]::TryParse(
            $text,
            [Globalization.NumberStyles]::Any,
            [Globalization.CultureInfo]::InvariantCulture,
            [ref]$number
        )
    ) {
        return $number
    }

    return 0
}

# =====================================================
# VIDEO QUALITY EVALUATION
# =====================================================

function Evaluate-Video {

    param(
        $Original,
        $Final
    )

    if ($null -eq $Original -or $null -eq $Final) {
        return "REPAIR"
    }

    $origDur = Convert-ToDouble $Original.DurationSec
    $finDur  = Convert-ToDouble $Final.Duration

    if ($origDur -gt 0 -and $finDur -gt 0) {

        $diff = [math]::Abs(
            $origDur - $finDur
        )

        if ($diff -gt 1) {
            return "REPAIR"
        }
    }

    if (
        -not [string]::IsNullOrWhiteSpace(
            [string]$Final.IntegrityCheck
        )
    ) {

        if ($Final.IntegrityCheck -ne "OK") {
            return "REPAIR"
        }
    }

    $origW = 0
    $origH = 0
    $finW  = 0
    $finH  = 0

    [int]::TryParse(
        [string]$Original.Width,
        [ref]$origW
    ) | Out-Null

    [int]::TryParse(
        [string]$Original.Height,
        [ref]$origH
    ) | Out-Null

    [int]::TryParse(
        [string]$Final.Width,
        [ref]$finW
    ) | Out-Null

    [int]::TryParse(
        [string]$Final.Height,
        [ref]$finH
    ) | Out-Null

    if (
        $origW -gt 0 -and
        $origH -gt 0 -and
        (
            $finW -gt $origW -or
            $finH -gt $origH
        )
    ) {
        return "REVIEW"
    }

    $ratio = Convert-ToDouble $Final.RatioPercent

    if ($ratio -gt 95) {

        $bitrate = Convert-ToDouble $Final.Bitrate

        if ($bitrate -gt 1200000) {
            return "RECOMPRESS"
        }

        return "RECOMPRESS"
    }

    return "VALID"
}

# =====================================================
# MAIN
# =====================================================

$processed = 0
$success   = 0
$failed    = 0
$AuditRecords = New-Object System.Collections.ArrayList

$line = 0
$cursor = Get-Cursor
$state = Load-State

Write-AuditInfo "=== VIDEO AUDIT STARTED ==="
Write-AuditInfo "Personal OS: $PersonalOSRoot"
Write-AuditInfo "Registry: $RegistryCSV"
Write-AuditInfo "Cursor: $cursor"

# =====================================================
# LOAD MASTER REGISTRY
# =====================================================

$registryRows = Import-SmartCsv $RegistryCSV
$totalRows = $registryRows.Count

Write-AuditInfo "Registry rows: $totalRows"

# =====================================================
# PROCESS PENDING RETRIES
# =====================================================

foreach ($id in @($state.Items.Keys)) {

    $item = $state.Items[$id]

    if ($item.Status -ne "PENDING") {
        continue
    }

    Write-AuditInfo "Retry -> $id"

    $retryWorkerRow = Get-WorkerRow $id

    if (-not $retryWorkerRow) {
        continue
    }

    if ($retryWorkerRow.Status -ne "SUCCESS") {
        continue
    }

    $original = $registryRows |
        Where-Object {
            $_.RecordID -eq $id
        } |
        Select-Object -First 1

    if (-not $original) {

        Write-AuditError `
            "Retry source registry row missing: $id"

        continue
    }

    $result = Evaluate-Video `
        $original `
        $retryWorkerRow

    if ($result -eq "VALID") {

        $item.Status = "DONE"
        $item.Retry = 0

        Write-AuditSuccess `
            "RETRY SUCCESS: $id"
    }
    else {

        $item.Retry++

        if ($item.Retry -ge 2) {

            $item.Status = "DONE"

            Write-AuditInfo `
                "RETRY LOCKED: $id"
        }
        else {

            Push-RetryQueue `
                -RecordID $id `
                -FilePath $retryWorkerRow.FullPath `
                -NextStage $result `
                -Reason "Retry"

            Write-AuditInfo `
                "RETRY AGAIN: $id"
        }
    }

    Save-State $state
}

# =====================================================
# MAIN REGISTRY LOOP
# =====================================================

foreach ($row in $registryRows) {

    $line++

    if ($line -le $cursor) {
        continue
    }

    $processed++

    Write-AuditInfo `
        "Processing row $line"

    if ([string]::IsNullOrWhiteSpace($row.RecordID)) {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $null
            outcome = "FAILED"; error = "AUDIT_RECORD_ID_MISSING"; record_id = $null
            metadata = $null; operation = @{ audit_result = "INVALID_RECORD" }
        })
        Set-Cursor $line

        $state.Cursor = $line

        Save-State $state

        continue
    }

    $recordID = [string]$row.RecordID
    $decision = [string]$row.FinalDecision

    Write-AuditInfo `
        "RecordID=$recordID Decision=$decision"

    $stateItem = Get-StateItem `
        -State $state `
        -RecordID $recordID

    if (
        $stateItem -and
        $stateItem.Status -eq "DONE"
    ) {
        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $null
            outcome = "SKIPPED"; error = $null; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "ALREADY_AUDITED"; decision = $decision }
        })
        continue
    }

    # =================================================
    # MANUAL REVIEW
    # =================================================

    if ($decision -eq "MANUAL_REVIEW_REQUIRED") {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $null
            outcome = "SKIPPED"; error = $null; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "MANUAL_REVIEW_REQUIRED"; decision = $decision }
        })
        Write-AuditIntervention `
            "MANUAL REVIEW REQUIRED: $recordID"

        Set-StateItem `
            -State $state `
            -RecordID $recordID `
            -Status "DONE" `
            -Retry 0

        Set-Cursor $line

        continue
    }

    # =================================================
    # ALREADY OPTIMAL
    # =================================================

    if ($decision -eq "SKIP_ALREADY_OPTIMAL") {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $null
            outcome = "SKIPPED"; error = $null; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "ALREADY_OPTIMAL"; decision = $decision }
        })
        Set-StateItem `
            -State $state `
            -RecordID $recordID `
            -Status "DONE" `
            -Retry 0

        Set-Cursor $line

        continue
    }

    # =================================================
    # RESOLVE WORKER REGISTRY
    # =================================================

    $registry = Resolve-Registry $decision
    $workerRow = $null

    switch ($registry) {

        $CompressCSV {

            if ($compressIndex.ContainsKey($recordID)) {
                $workerRow = $compressIndex[$recordID]
            }
        }

        $RepairCSV {

            if ($repairIndex.ContainsKey($recordID)) {
                $workerRow = $repairIndex[$recordID]
            }
        }

        $SpeedCSV {

            if ($speedIndex.ContainsKey($recordID)) {
                $workerRow = $speedIndex[$recordID]
            }
        }
    }

    # =================================================
    # WORKER MISSING
    # =================================================

    if (-not $workerRow) {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $null
            outcome = "FAILED"; error = "WORKER_REGISTRY_RECORD_MISSING"; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "WORKER_RESULT_MISSING"; decision = $decision }
        })
        Write-AuditError `
            "Worker row missing: $recordID"

        Set-StateItem `
            -State $state `
            -RecordID $recordID `
            -Status "PENDING" `
            -Retry 1

        Set-Cursor $line

        continue
    }

    # =================================================
    # WORKER RESULT
    #
    # IMPORTANT:
    # Worker registry Status is business output.
    # This worker does not confuse it with execution
    # lifecycle of the current audit worker.
    # =================================================

    if ($workerRow.Status -ne "SUCCESS") {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = [string]$workerRow.FullPath
            outcome = "PENDING"; error = "WORKER_STAGE_NOT_SUCCESSFUL:$($workerRow.Status)"; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "WAITING_FOR_WORKER_SUCCESS"; decision = $decision }
        })
        Write-AuditInfo `
            "Worker business result not successful: $recordID -> $($workerRow.Status)"

        Set-StateItem `
            -State $state `
            -RecordID $recordID `
            -Status "PENDING" `
            -Retry 1

        Set-Cursor $line

        continue
    }

    # =================================================
    # REPAIR QUALITY FILTER
    # =================================================

    if ($registry -eq $RepairCSV) {

        $health = [string]$workerRow.FinalHealthScore

        if (
            $health -ne "GOOD" -and
            $health -ne "MEDIUM"
        ) {

            [void]$AuditRecords.Add([ordered]@{
                file = [string]$row.FileName; source = $null; destination = [string]$workerRow.FullPath
                outcome = "SKIPPED"; error = "REPAIR_QUALITY_BELOW_AUDIT_THRESHOLD"; record_id = $recordID
                metadata = $null; operation = @{ audit_result = "LOW_REPAIR_QUALITY"; health = $health }
            })
            Write-AuditIntervention `
                "SKIP REPAIR LOW QUALITY: $recordID"

            Set-StateItem `
                -State $state `
                -RecordID $recordID `
                -Status "DONE" `
                -Retry 0

            Set-Cursor $line

            continue
        }
    }

    # =================================================
    # WORKER FILE
    # =================================================

    $file = [string]$workerRow.FullPath

    if (
        [string]::IsNullOrWhiteSpace($file) -or
        -not (Test-Path -LiteralPath $file)
    ) {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $file
            outcome = "FAILED"; error = "AUDIT_TARGET_FILE_MISSING"; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "FILE_MISSING" }
        })
        Write-AuditError `
            "File missing: $file"

        Set-StateItem `
            -State $state `
            -RecordID $recordID `
            -Status "PENDING" `
            -Retry 1

        Set-Cursor $line

        continue
    }

    # =================================================
    # FILE STABILITY
    # =================================================

    $stable = Test-Stable $file

    if (-not $stable) {

        [void]$AuditRecords.Add([ordered]@{
            file = [string]$row.FileName; source = $null; destination = $file
            outcome = "PENDING"; error = "AUDIT_TARGET_FILE_NOT_STABLE"; record_id = $recordID
            metadata = $null; operation = @{ audit_result = "WAITING_FOR_FILE_STABILITY" }
        })
        Write-AuditIntervention `
            "File not stable: $file"

        Set-StateItem `
            -State $state `
            -RecordID $recordID `
            -Status "PENDING" `
            -Retry 1

        continue
    }

    # =================================================
    # EVALUATE
    # =================================================

    $result = Evaluate-Video `
        $row `
        $workerRow

    $AuditRecordOutcome = if ($result -eq "REVIEW") { "SKIPPED" } elseif ($result -in @("VALID", "RECOMPRESS", "REPAIR")) { "SUCCESS" } else { "FAILED" }
    $AuditRecordError = if ($AuditRecordOutcome -eq "FAILED") { "UNKNOWN_AUDIT_RESULT:$result" } else { $null }
    [void]$AuditRecords.Add([ordered]@{
        file = [string]$row.FileName; source = $null; destination = $file
        outcome = $AuditRecordOutcome; error = $AuditRecordError; record_id = $recordID
        metadata = @{
            size_mb = Convert-ToDouble $row.FileSizeMB
            duration_seconds = Convert-ToDouble $row.DurationSec
            resolution = @{ width = $row.Width; height = $row.Height }
            video_codec = $row.VideoCodec; audio_codec = $row.AudioCodec
            frame_rate = Convert-ToDouble $row.FPS_avg; bitrate_kbps = Convert-ToDouble $row.BitrateKbps
            sha256 = $row.SHA256
        }
        operation = @{ audit_result = $result; decision = $decision }
    })

    Write-AuditInfo `
        "AUDIT RESULT -> $result -> $file"

    switch ($result) {

        # =================================================
        # VALID
        # =================================================

        "VALID" {

            $success++

            Set-StateItem `
                -State $state `
                -RecordID $recordID `
                -Status "DONE" `
                -Retry 0

            Write-AuditSuccess `
                "VALID: $file"
        }

        # =================================================
        # RECOMPRESS
        # =================================================

        "RECOMPRESS" {

            $success++

            $stateItem = Get-StateItem `
                -State $state `
                -RecordID $recordID

            $retry = 1

            if ($stateItem) {
                $retry = $stateItem.Retry + 1
            }

            if ($retry -ge 2) {

                Set-StateItem `
                    -State $state `
                    -RecordID $recordID `
                    -Status "DONE" `
                    -Retry $retry

                Write-AuditInfo `
                    "LOCKED AFTER RETRY: $recordID"

                break
            }

            Set-StateItem `
                -State $state `
                -RecordID $recordID `
                -Status "PENDING" `
                -Retry $retry

            Push-RetryQueue `
                -RecordID $recordID `
                -FilePath $file `
                -NextStage "COMPRESS" `
                -Reason "AuditRecompress"

            Write-AuditInfo `
                "RECOMPRESS: $file"
        }

        # =================================================
        # REPAIR
        # =================================================

        "REPAIR" {

            $success++

            $stateItem = Get-StateItem `
                -State $state `
                -RecordID $recordID

            $retry = 1

            if ($stateItem) {
                $retry = $stateItem.Retry + 1
            }

            if ($retry -ge 2) {

                Set-StateItem `
                    -State $state `
                    -RecordID $recordID `
                    -Status "DONE" `
                    -Retry $retry

                Write-AuditInfo `
                    "LOCKED AFTER RETRY: $recordID"

                break
            }

            Set-StateItem `
                -State $state `
                -RecordID $recordID `
                -Status "PENDING" `
                -Retry $retry

            Push-RetryQueue `
                -RecordID $recordID `
                -FilePath $file `
                -NextStage "REPAIR" `
                -Reason "AuditRepair"

            Write-AuditInfo `
                "REPAIR: $file"
        }

        # =================================================
        # REVIEW
        # =================================================

        "REVIEW" {

            Write-AuditIntervention `
                "REVIEW REQUIRED: $file"

            Set-StateItem `
                -State $state `
                -RecordID $recordID `
                -Status "DONE" `
                -Retry 0
        }

        # =================================================
        # UNKNOWN
        # =================================================

        default {

            $failed++

            Set-StateItem `
                -State $state `
                -RecordID $recordID `
                -Status "DONE" `
                -Retry 0

            Write-AuditError `
                "UNKNOWN AUDIT RESULT: $result -> $file"
        }
    }

    # =================================================
    # CHECKPOINT
    # =================================================

    Set-Cursor $line

    $state.Cursor = $line

    Save-State $state
}

# =====================================================
# FINAL STATE
# =====================================================

$state.Cursor = $line

Save-State $state

# =====================================================
# BUSINESS RESULT
# =====================================================

if ($processed -eq 0) {

    $Result = "EMPTY"
}
elseif (
    $failed -gt 0 -and
    $success -eq 0
) {

    $Result = "FAILED"
}
elseif ($failed -gt 0) {

    $Result = "PARTIAL"
}
else {

    $Result = "SUCCESS"
}

$RecordFailureCount = @($AuditRecords | Where-Object { $_.outcome -eq "FAILED" }).Count
$RecordPendingCount = @($AuditRecords | Where-Object { $_.outcome -eq "PENDING" }).Count
if ($RecordFailureCount -gt $failed) { $failed = $RecordFailureCount }
if ($RecordFailureCount -gt 0 -and $success -eq 0) {
    $Result = "FAILED"
}
elseif ($RecordFailureCount -gt 0 -or $RecordPendingCount -gt 0) {
    if ($Result -ne "FAILED") { $Result = "PARTIAL" }
}

# =====================================================
# COMPLETE WORKER
#
# IMPORTANT:
# Business FAILED/PARTIAL does NOT mean the worker
# execution failed.
#
# Complete-Worker must therefore emit:
#
# execution_state = COMPLETED
# status          = COMPLETED
# result          = SUCCESS/PARTIAL/FAILED/EMPTY
# =====================================================

Complete-Worker `
    -Worker $Worker `
    -Result $Result `
    -Data @{
        processed = $processed
        success   = $success
        failed    = $failed
        records   = @($AuditRecords.ToArray())
        cursor    = $line
        registry  = $RegistryCSV
        signal    = $SignalPath
        version   = "1.1.0"
    }

Write-AuditInfo `
    "Processed: $processed"

Write-AuditInfo `
    "Success: $success"

Write-AuditInfo `
    "Failed: $failed"

Write-AuditSuccess `
    "=== VIDEO AUDIT EXECUTION COMPLETED ==="

exit 0
'@

    $videocompress = @'
# ============================================================
# KAYA PERSONAL OS — VIDEO COMPRESS WORKER
# ============================================================

[CmdletBinding()]
param (
    [string]$InputPath      = "",
    [string]$PersonalOSRoot = "",
    [string]$OutputPath     = "",
    [string]$RegistryPath   = ""
)

# ============================================================
# PROCESS CONFIGURATION
# ============================================================

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues['Out-File:Encoding'] = 'utf8'

# ============================================================
# SCRIPT ROOT
# ============================================================

$ScriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

if ([string]::IsNullOrWhiteSpace($ScriptRoot)) {
    $ScriptRoot = (Get-Location).Path
}

# ============================================================
# NEXUS CONTEXT
# ============================================================

if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {

    Write-Error "NEXUS_CONTEXT_PATH is not configured."
    exit 1
}

$ContextPath = $env:NEXUS_CONTEXT_PATH

if (-not (Test-Path -LiteralPath $ContextPath)) {

    Write-Error `
        "NEXUS context not found: $ContextPath"

    exit 1
}

# ============================================================
# COMMON WORKER RUNTIME
# ============================================================

# Resolve PERSONAL-OS root from the explicit parameter when supplied;
# otherwise derive it from ...\PERSONAL-OS\SERVICES\media\workers.
if (-not [string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
    $ResolvedPersonalOSRoot = [System.IO.Path]::GetFullPath($PersonalOSRoot)
}
else {
    $ResolvedPersonalOSRoot = $ScriptRoot
    for ($i = 0; $i -lt 3; $i++) {
        $ResolvedPersonalOSRoot = Split-Path -Parent $ResolvedPersonalOSRoot
    }
}

$CommonRuntime = Join-Path `
    $ResolvedPersonalOSRoot `
    "SYSTEM\constitution\worker.runtime.ps1"

if (-not (Test-Path -LiteralPath $CommonRuntime -PathType Leaf)) {
    Write-Error "Common worker runtime not found: $CommonRuntime"
    Write-Error "Check that PERSONAL-OS contains SYSTEM\constitution\worker.runtime.ps1."
    exit 1
}

. $CommonRuntime

# ============================================================
# INITIALIZE WORKER
# ============================================================

$Worker = $null

try {

    $Worker = Initialize-WorkerRuntime `
        -Name "video.compress" `
        -Service "media" `
        -Stage "compress" `
        -ContextPath $ContextPath `
        -PersonalOSRoot $PersonalOSRoot

}
catch {

    Write-Error `
        "Unable to initialize video.compress worker."

    Write-Error `
        $_.Exception.Message

    exit 1
}

# ============================================================
# COMMON PATHS
# ============================================================

$Paths = $Worker.Paths

$DefaultInput = $Paths.MediaCompress
$DefaultOutput = $Paths.MediaOutput
$ReviewFailedPath = Join-Path $Paths.MediaReview "failed"
$SkipPath = $Paths.MediaSkip

$SignalPath = $Paths.Signal

$RegistryDirectory = $Paths.MediaRegistry

$DefaultRegistry = Join-Path `
    $RegistryDirectory `
    "video.compress.registry.csv"

# ============================================================
# RESOLVE OPTIONAL OVERRIDES
# ============================================================

if ([string]::IsNullOrWhiteSpace($InputPath)) {
    $InputPath = $DefaultInput
}

if ([string]::IsNullOrWhiteSpace($OutputPath)) {
    $OutputPath = $DefaultOutput
}

if ([string]::IsNullOrWhiteSpace($RegistryPath)) {
    $RegistryPath = $DefaultRegistry
}

# ============================================================
# DIRECTORY INITIALIZATION
# ============================================================

try {

    Ensure-WorkerDirectories `
        -Worker $Worker

    New-Item `
        -ItemType Directory `
        -Force `
        -Path `
            $InputPath,
            $OutputPath,
            $ReviewFailedPath,
            $SkipPath,
            $RegistryDirectory |
        Out-Null

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error `
            "Unable to initialize worker directories: $($_.Exception.Message)"

    exit 1
}

# ============================================================
# START LOG
# ============================================================

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "=== VIDEO COMPRESS WORKER STARTED ==="

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "Input=$InputPath"

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "Output=$OutputPath"

# ============================================================
# EXTERNAL DEPENDENCIES
# ============================================================

try {

    $FFmpegCommand = Get-Command `
        ffmpeg `
        -ErrorAction SilentlyContinue

    $FFprobeCommand = Get-Command `
        ffprobe `
        -ErrorAction SilentlyContinue

    if (-not $FFmpegCommand) {

        Write-WorkerError `
            -Worker $Worker `
            -Message "FFmpeg executable not found."

        Fail-WorkerExecution `
            -Worker $Worker `
            -Error "FFmpeg executable not found."

        exit 1
    }

    if (-not $FFprobeCommand) {

        Write-WorkerError `
            -Worker $Worker `
            -Message "FFprobe executable not found."

        Fail-WorkerExecution `
            -Worker $Worker `
            -Error "FFprobe executable not found."

        exit 1
    }

    $FFmpegPath = $FFmpegCommand.Source
    $FFprobePath = $FFprobeCommand.Source

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "FFmpeg=$FFmpegPath"

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "FFprobe=$FFprobePath"

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error $_.Exception.Message

    exit 1
}

# ============================================================
# INPUT VALIDATION
# ============================================================

if (-not (Test-Path -LiteralPath $InputPath)) {

    Write-WorkerError `
        -Worker $Worker `
        -Message "Input path not found: $InputPath"

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error "Input path not found: $InputPath"

    exit 1
}

# ============================================================
# FILE MOVE + RECORD ID
# ============================================================

function Move-WithRecord {
    param(
        [Parameter(Mandatory = $true)][string]$SourcePath,
        [Parameter(Mandatory = $true)][string]$DestinationDirectory
    )

    if (-not (Test-Path -LiteralPath $SourcePath -PathType Leaf)) {
        throw "MEDIA_SOURCE_MISSING: $SourcePath"
    }

    New-Item -ItemType Directory -Path $DestinationDirectory -Force -ErrorAction Stop | Out-Null
    $RecordID = Get-OrCreateMediaRecordId -FilePath $SourcePath
    $FileName = [System.IO.Path]::GetFileName($SourcePath)
    $DestinationPath = Join-Path $DestinationDirectory $FileName

    if (Test-Path -LiteralPath $DestinationPath) {
        $Base = [System.IO.Path]::GetFileNameWithoutExtension($FileName)
        $Ext = [System.IO.Path]::GetExtension($FileName)
        $DestinationPath = Join-Path $DestinationDirectory ("{0}_{1}{2}" -f $Base, $RecordID.Substring(0, [Math]::Min(8, $RecordID.Length)), $Ext)
    }

    $TempSidecar = "$DestinationPath.recordid.$([guid]::NewGuid().ToString('N')).tmp"
    $DestinationSidecar = "$DestinationPath.recordid"
    try {
        [System.IO.File]::WriteAllText($TempSidecar, $RecordID, (New-Object System.Text.UTF8Encoding($false)))
        Move-Item -LiteralPath $SourcePath -Destination $DestinationPath -ErrorAction Stop
        Move-Item -LiteralPath $TempSidecar -Destination $DestinationSidecar -Force -ErrorAction Stop

        $SourceSidecar = "$SourcePath.recordid"
        if (Test-Path -LiteralPath $SourceSidecar -PathType Leaf) {
            Remove-Item -LiteralPath $SourceSidecar -Force -ErrorAction Stop
        }
    }
    catch {
        if ((Test-Path -LiteralPath $DestinationPath -PathType Leaf) -and
            -not (Test-Path -LiteralPath $SourcePath -PathType Leaf)) {
            try { Move-Item -LiteralPath $DestinationPath -Destination $SourcePath -ErrorAction Stop } catch { }
        }
        throw
    }
    finally {
        if (Test-Path -LiteralPath $TempSidecar -PathType Leaf) {
            Remove-Item -LiteralPath $TempSidecar -Force -ErrorAction SilentlyContinue
        }
    }

    if (-not (Test-Path -LiteralPath $DestinationPath -PathType Leaf) -or
        -not (Test-Path -LiteralPath $DestinationSidecar -PathType Leaf)) {
        throw "MEDIA_MOVE_VERIFICATION_FAILED: $DestinationPath"
    }

    return $DestinationPath
}

# ============================================================
# VIDEO METADATA
# ============================================================

function Get-VideoMetadata {

    param (
        [Parameter(Mandatory = $true)]
        [string]$FilePath
    )

    $Meta = [ordered]@{

        SHA256     = ""
        SizeMB     = 0
        SizeBytes  = [int64]0
        Duration   = 0
        Bitrate    = 0
        Width      = 0
        Height     = 0
        VideoCodec = ""
        AudioCodec = ""
        FPS        = 0
        NbFrames   = 0
    }

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        return $Meta
    }

    try {

        # ----------------------------------------------------
        # SHA256
        # ----------------------------------------------------

        $SHA =
            [System.Security.Cryptography.SHA256]::Create()

        try {

            $Stream =
                [System.IO.File]::OpenRead(
                    $FilePath
                )

            try {

                $Hash =
                    $SHA.ComputeHash(
                        $Stream
                    )

            }
            finally {

                $Stream.Close()
                $Stream.Dispose()
            }

        }
        finally {

            $SHA.Dispose()
        }

        $Meta.SHA256 = (
            [BitConverter]::ToString(
                $Hash
            ) -replace "-", ""
        ).ToLowerInvariant()

        # ----------------------------------------------------
        # FILE SIZE
        # ----------------------------------------------------

        $File =
            Get-Item `
                -LiteralPath $FilePath

        $Meta.SizeBytes = [int64]$File.Length
        $Meta.SizeMB =
            [math]::Round(
                ($File.Length / 1MB),
                3
            )

        # ----------------------------------------------------
        # FFPROBE
        # ----------------------------------------------------

        $Probe =
            & $FFprobePath `
                -v error `
                -show_entries `
                    "format=duration,bit_rate:stream=codec_type,codec_name,width,height,r_frame_rate,nb_frames" `
                -of json `
                -- `
                $FilePath `
                2>$null

        if (
            -not [string]::IsNullOrWhiteSpace(
                ($Probe -join "`n")
            )
        ) {

            $JSON =
                $Probe -join "`n" |
                ConvertFrom-Json

            # ------------------------------------------------
            # FORMAT
            # ------------------------------------------------

            if ($JSON.format) {

                if (
                    $null -ne
                    $JSON.format.duration
                ) {

                    $Meta.Duration =
                        [math]::Round(
                            [double]$JSON.format.duration,
                            2
                        )
                }

                if (
                    $null -ne
                    $JSON.format.bit_rate
                ) {

                    $Meta.Bitrate =
                        [int64]$JSON.format.bit_rate
                }
            }

            # ------------------------------------------------
            # VIDEO STREAM
            # ------------------------------------------------

            if ($JSON.streams) {

                $VideoStream =
                    $JSON.streams |
                    Where-Object {
                        $_.codec_type -eq "video"
                    } |
                    Select-Object -First 1

                if ($VideoStream) {

                    $Meta.VideoCodec =
                        $VideoStream.codec_name

                    $Meta.Width =
                        [int]$VideoStream.width

                    $Meta.Height =
                        [int]$VideoStream.height

                    $FPSRaw =
                        $VideoStream.r_frame_rate

                    if (
                        $FPSRaw -and
                        $FPSRaw -match "/"
                    ) {

                        $Parts =
                            $FPSRaw.Split("/")

                        $Numerator =
                            [double]$Parts[0]

                        $Denominator =
                            [double]$Parts[1]

                        if (
                            $Denominator -ne 0
                        ) {

                            $Meta.FPS =
                                [math]::Round(
                                    (
                                        $Numerator /
                                        $Denominator
                                    ),
                                    2
                                )
                        }
                    }
                    elseif ($FPSRaw) {

                        $Meta.FPS =
                            [double]$FPSRaw
                    }

                    if (
                        $VideoStream.nb_frames
                    ) {

                        $Meta.NbFrames = [int64]$VideoStream.nb_frames
                    }
                    elseif (
                        $Meta.FPS -gt 0 -and
                        $Meta.Duration -gt 0
                    ) {

                        $Meta.NbFrames =
                            [math]::Round(
                                (
                                    $Meta.FPS *
                                    $Meta.Duration
                                )
                            )
                    }
                }

                # ------------------------------------------------
                # AUDIO STREAM
                # ------------------------------------------------

                $AudioStream =
                    $JSON.streams |
                    Where-Object {
                        $_.codec_type -eq "audio"
                    } |
                    Select-Object -First 1

                if ($AudioStream) {

                    $Meta.AudioCodec =
                        $AudioStream.codec_name
                }
            }
        }
    }
    catch {

        Write-WorkerLog `
            -Worker $Worker `
            -Level WARN `
            -Message "Metadata collection failed: $FilePath"

        Write-WorkerError `
            -Worker $Worker `
            -Message `
                "$FilePath :: $($_.Exception.Message)"
    }

    return $Meta
}

# ============================================================
# COMPRESS VIDEO
# ============================================================

function Compress-Video {

    param (
        [Parameter(Mandatory = $true)]
        [string]$InputFile
    )

    $Extension =
        [System.IO.Path]::GetExtension(
            $InputFile
        )

    $Name =
        [System.IO.Path]::GetFileNameWithoutExtension(
            $InputFile
        )

    $OutputFile =
        Join-Path `
            $OutputPath `
            (
                $Name +
                "_COMPRESSED" +
                $Extension
            )

    # --------------------------------------------------------
    # ORIGINAL METADATA
    # --------------------------------------------------------

    $Meta =
        Get-VideoMetadata `
            -FilePath $InputFile

    # --------------------------------------------------------
    # COMPRESSION FLOOR
    # --------------------------------------------------------

    if (
        $Meta.Duration -ge 300 -and
        $Meta.Bitrate -le 1200000 -and
        $Meta.SizeMB -lt 15
    ) {

        Write-WorkerLog `
            -Worker $Worker `
            -Level INFO `
            -Message `
                "Already below compression floor: $InputFile"

        $SkippedPath =
            Move-WithRecord `
                -SourcePath $InputFile `
                -DestinationDirectory $SkipPath

        return @{
            Path    = $SkippedPath
            Note    = "SKIPPED"
            Skipped = $true
        }
    }

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "Compressing: $InputFile"

    # --------------------------------------------------------
    # FFMPEG
    # --------------------------------------------------------

    $Arguments = @(
        "-y"

        "-threads"
        "0"

        "-fflags"
        "+discardcorrupt"

        "-err_detect"
        "ignore_err"

        "-i"
        $InputFile

        "-map"
        "0:v:0?"

        "-map"
        "0:a?"

        "-vf"
        "scale='if(gt(iw,1920),1920,iw)':-2"

        "-c:v"
        "libx264"

        # Slower preset improves compression efficiency at the same quality.
        "-preset"
        "slow"

        # Stronger compression target than the previous CRF 23.
        "-crf"
        "30"

        "-pix_fmt"
        "yuv420p"

        "-movflags"
        "+faststart"

        "-max_muxing_queue_size"
        "1024"

        "-c:a"
        "aac"

        "-b:a"
        "64k"

        "-loglevel"
        "error"

        $OutputFile
    )

    $FFmpegOutput = @(& $FFmpegPath @Arguments 2>&1)
    $FFmpegExitCode = $LASTEXITCODE

    if ($FFmpegExitCode -ne 0) {
        $FFmpegDetail = (($FFmpegOutput | ForEach-Object { [string]$_ }) -join " ").Trim()
        if (Test-Path -LiteralPath $OutputFile -PathType Leaf) {
            Remove-Item -LiteralPath $OutputFile -Force -ErrorAction SilentlyContinue
        }
        throw "FFMPEG_COMPRESS_FAILED: file=$InputFile exit_code=$FFmpegExitCode detail=$FFmpegDetail"
    }

    if (-not (
        Test-Path `
            -LiteralPath $OutputFile `
            -PathType Leaf
    )) {

        throw `
            "Compression output was not created: $OutputFile"
    }

    return @{
        Path    = $OutputFile
        Note    = "COMPRESSED"
        Skipped = $false
    }
}

# ============================================================
# VALIDATE COMPRESSED FILE
# ============================================================

function Validate-CompressedFile {

    param (
        [Parameter(Mandatory = $true)]
        [string]$OriginalPath,

        [Parameter(Mandatory = $true)]
        [string]$OutputFile,

        [Parameter(Mandatory = $true)]
        $OriginalMeta,

        [Parameter(Mandatory = $true)]
        $CompressedMeta
    )

    if (-not (
        Test-Path `
            -LiteralPath $OutputFile `
            -PathType Leaf
    )) {

        return $false
    }

    $OutputItem =
        Get-Item `
            -LiteralPath $OutputFile

    if ($OutputItem.Length -le 0) {
        return $false
    }

    # A compression result must be strictly smaller in exact bytes.
    # Rounded SizeMB values are not precise enough for this decision.
    $OriginalItem = Get-Item -LiteralPath $OriginalPath -ErrorAction Stop
    if ($OutputItem.Length -ge $OriginalItem.Length) {
        return $false
    }

    if ($CompressedMeta.Duration -le 0) {
        return $false
    }

    if ($CompressedMeta.Bitrate -le 0) {
        return $false
    }

    if ($OriginalMeta.Duration -le 0) {
        return $false
    }

    $DurationLoss = 100 * (($OriginalMeta.Duration - $CompressedMeta.Duration) / $OriginalMeta.Duration)

    if ($DurationLoss -gt 5) {
        return $false
    }

    # --------------------------------------------------------
    # DECODE TEST
    # --------------------------------------------------------

    $ValidationOutput =
        & $FFmpegPath `
            -v error `
            -i $OutputFile `
            -f null `
            - `
            2>&1

    if (
        -not [string]::IsNullOrWhiteSpace(
            ($ValidationOutput -join "`n")
        )
    ) {

        return $false
    }

    return $true
}

# ============================================================
# REGISTRY INITIALIZATION
# ============================================================

try {

    if (-not (
        Test-Path `
            -LiteralPath $RegistryPath
    )) {

        $RegistryHeader =
            "RecordID;CompressID;Date;FileName;FullPath;" +
            "SHA256;SizeMB;Duration;NbFrames;FPS;" +
            "VideoCodec;AudioCodec;Bitrate;Width;Height;" +
            "RatioPercent;DurationLossPercent;" +
            "IntegrityCheck;Valid;Status;Note"

        $RegistryHeader |
            Out-File `
                -LiteralPath $RegistryPath `
                -Encoding UTF8
    }

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error `
            "Unable to initialize compression registry: $($_.Exception.Message)"

    exit 1
}

# ============================================================
# DISCOVER VIDEO FILES
# ============================================================

try {

    $Files = @(
        Get-ChildItem `
            -LiteralPath $InputPath `
            -File `
            -Recurse `
            -ErrorAction SilentlyContinue |
        Where-Object {

            # Common runtime determines the canonical video
            # extensions. .d.ts is explicitly not a video.
            (Test-IsVideoFile -Path $_.FullName) -and
            ($_.Name -notmatch '\.d\.ts$')
        }
    )

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error `
            "Unable to enumerate compression input: $($_.Exception.Message)"

    exit 1
}

$Processed = 0
$Success = 0
$Failed = 0
$Skipped = 0
$StageRecords = New-Object System.Collections.ArrayList

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "Video files detected: $($Files.Count)"

# ============================================================
# EMPTY INPUT
# ============================================================

if ($Files.Count -eq 0) {

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "No video files available for compression."

    Complete-Worker `
        -Worker $Worker `
        -Result "EMPTY" `
        -Data @{
            processed = 0
            success   = 0
            failed    = 0
            skipped   = 0
            records   = @()
            paths     = @{
                input    = $InputPath
                output   = $OutputPath
                review_failed = $ReviewFailedPath
                skip     = $SkipPath
                registry = $RegistryPath
            }
        }

    exit 0
}

# ============================================================
# PROCESS
# ============================================================

foreach ($File in $Files) {

    $Processed++

    $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName

    $InputRecord =
        "$($File.FullName).recordid"

    if (
        Test-Path `
            -LiteralPath $InputRecord
    ) {

        $RecordID =
            (
                Get-Content `
                    -LiteralPath $InputRecord `
                    -Raw
            ).Trim()
    }

    if (
        [string]::IsNullOrWhiteSpace(
            $RecordID
        )
    ) {

        $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName

        Write-WorkerIntervention `
            -Worker $Worker `
            -Message `
                "Record ID sidecar missing: $($File.FullName)"
    }

    $OutputFile = ""
    $CompressedMeta = $null
    $OriginalMeta = $null
    $FileError = $null

    $Ratio = 0
    $DurationLossPercent = 0
    $IntegrityCheck = "ERROR"
    $Valid = $false
    $Status = "FAILED"
    $Note = ""
    $RegistryWritten = $false

    try {

        Write-WorkerLog `
            -Worker $Worker `
            -Level INFO `
            -Message "Processing: $($File.FullName)"

        # ----------------------------------------------------
        # ORIGINAL METADATA
        # ----------------------------------------------------

        $OriginalMeta =
            Get-VideoMetadata `
                -FilePath $File.FullName

        # ----------------------------------------------------
        # COMPRESS
        # ----------------------------------------------------

        $Compression =
            Compress-Video `
                -InputFile $File.FullName

        $OutputFile =
            $Compression.Path

        $Note =
            $Compression.Note

        # ----------------------------------------------------
        # SKIPPED
        # ----------------------------------------------------

        if ($Compression.Skipped) {

            $Skipped++

            $Status = "SKIPPED"
            $Valid = $true
            $IntegrityCheck = "OK"

            $CompressedMeta =
                Get-VideoMetadata `
                    -FilePath $OutputFile

            Write-WorkerLog `
                -Worker $Worker `
                -Level INFO `
                -Message `
                    "Compression skipped: $OutputFile"
        }
        else {

            # ------------------------------------------------
            # COMPRESSED METADATA
            # ------------------------------------------------

            $CompressedMeta =
                Get-VideoMetadata `
                    -FilePath $OutputFile

            # ------------------------------------------------
            # VALIDATION
            # ------------------------------------------------

            $Valid =
                Validate-CompressedFile `
                    -OriginalPath $File.FullName `
                    -OutputFile $OutputFile `
                    -OriginalMeta $OriginalMeta `
                    -CompressedMeta $CompressedMeta

            if ($Valid) {
                $IntegrityCheck = "OK"
            }
            else {
                $IntegrityCheck = "ERROR"
            }

            # ------------------------------------------------
            # SIZE RATIO
            # ------------------------------------------------

            if (
                [int64]$OriginalMeta.SizeBytes -gt 0
            ) {

                $Ratio = 100 * (
                    ([double]$OriginalMeta.SizeBytes - [double]$CompressedMeta.SizeBytes) /
                    [double]$OriginalMeta.SizeBytes
                )

                $Ratio =
                    [math]::Round(
                        $Ratio,
                        2
                    )
            }

            # ------------------------------------------------
            # DURATION LOSS
            # ------------------------------------------------

            if (
                $OriginalMeta.Duration -gt 0
            ) {

                $DurationLoss = 100 * (($OriginalMeta.Duration - $CompressedMeta.Duration) / $OriginalMeta.Duration)

                $DurationLoss =
                    [math]::Round(
                        $DurationLoss,
                        2
                    )
            }

            # ------------------------------------------------
            # OUTPUT DECISION
            # ------------------------------------------------

            if (
                $Valid -and
                (
                    [int64]$CompressedMeta.SizeBytes -lt
                    [int64]$OriginalMeta.SizeBytes
                )
            ) {

                $Status = "SUCCESS"

                $Success++

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level SUCCESS `
                    -Message `
                        "COMPRESS SUCCESS: $OutputFile"

                # --------------------------------------------
                # REMOVE ORIGINAL
                # --------------------------------------------

                $OutputRecord = "$OutputFile.recordid"
                if (-not (Test-Path -LiteralPath $InputRecord -PathType Leaf)) {
                    throw "MEDIA_RECORD_SIDECAR_MISSING: $InputRecord"
                }

                Copy-Item -LiteralPath $InputRecord -Destination $OutputRecord -Force -ErrorAction Stop
                $CopiedRecordID = (Get-Content -LiteralPath $OutputRecord -Raw -ErrorAction Stop).Trim()
                if ($CopiedRecordID -ne $RecordID) {
                    throw "MEDIA_RECORD_SIDECAR_VERIFY_FAILED: $OutputRecord"
                }

                Remove-Item -LiteralPath $File.FullName -Force -ErrorAction Stop
                Remove-Item -LiteralPath $InputRecord -Force -ErrorAction Stop

            }
            else {

                $OriginalBytes = [int64]$OriginalMeta.SizeBytes
                $CompressedBytes = [int64]$CompressedMeta.SizeBytes
                Write-WorkerLog `
                    -Worker $Worker `
                    -Level WARN `
                    -Message `
                        "COMPRESSION_OUTPUT_REJECTED | file=$($File.Name) | original_bytes=$OriginalBytes | output_bytes=$CompressedBytes | reason=OUTPUT_NOT_SMALLER_OR_VALIDATION_FAILED"

                if (
                    Test-Path `
                        -LiteralPath $OutputFile
                ) {

                    Remove-Item `
                        -LiteralPath $OutputFile `
                        -Force `
                        -ErrorAction SilentlyContinue
                }

                $MovedPath =
                    Move-WithRecord `
                        -SourcePath $File.FullName `
                        -DestinationDirectory $SkipPath

                $OutputFile = $MovedPath

                $Status = "SKIPPED"
                $Note = if ($CompressedBytes -ge $OriginalBytes) {
                    "REJECTED_OUTPUT_NOT_SMALLER"
                } else {
                    "REJECTED_VALIDATION_FAILED"
                }

                $Skipped++

                Write-WorkerIntervention `
                    -Worker $Worker `
                    -Message `
                        "Compression rejected, original retained in skip: $($File.Name)"
            }
        }

        # ----------------------------------------------------
        # BUSINESS FAILURE
        # ----------------------------------------------------

        if (
            $Status -eq "FAILED"
        ) {

            if ([string]::IsNullOrWhiteSpace($FileError)) { $FileError = "COMPRESSION_VALIDATION_FAILED" }
            $Failed++

            if (
                Test-Path `
                    -LiteralPath $File.FullName
            ) {

                $MovedPath = Move-WithRecord `
                    -SourcePath $File.FullName `
                    -DestinationDirectory $ReviewFailedPath
                $OutputFile = $MovedPath
            }

            $Note = "SENT_TO_REVIEW"

            Write-WorkerLog `
                -Worker $Worker `
                -Level WARN `
                -Message `
                    "COMPRESS BUSINESS FAILURE: $($File.FullName)"

            Write-WorkerIntervention `
                -Worker $Worker `
                -Message `
                    "Video quarantined for review: $($File.FullName)"
        }

        # ----------------------------------------------------
        # REGISTRY
        # ----------------------------------------------------

        $RegistryEntry = [pscustomobject][ordered]@{
            RecordID = $RecordID
            CompressID = ([guid]::NewGuid()).ToString()
            Date = (Get-Date -Format "yyyy-MM-dd HH:mm:ss")
            FileName = $File.Name
            FullPath = $OutputFile
            SHA256 = if ($CompressedMeta) { $CompressedMeta.SHA256 } else { "" }
            SizeMB = if ($CompressedMeta) { $CompressedMeta.SizeMB } else { 0 }
            Duration = if ($CompressedMeta) { $CompressedMeta.Duration } else { 0 }
            NbFrames = if ($CompressedMeta) { $CompressedMeta.NbFrames } else { 0 }
            FPS = if ($CompressedMeta) { $CompressedMeta.FPS } else { 0 }
            VideoCodec = if ($CompressedMeta) { $CompressedMeta.VideoCodec } else { "" }
            AudioCodec = if ($CompressedMeta) { $CompressedMeta.AudioCodec } else { "" }
            Bitrate = if ($CompressedMeta) { $CompressedMeta.Bitrate } else { 0 }
            Width = if ($CompressedMeta) { $CompressedMeta.Width } else { 0 }
            Height = if ($CompressedMeta) { $CompressedMeta.Height } else { 0 }
            RatioPercent = $Ratio
            DurationLossPercent = $DurationLoss
            IntegrityCheck = $IntegrityCheck
            Valid = $Valid
            Status = $Status
            Note = $Note
        }

        $CsvLines = @($RegistryEntry | ConvertTo-Csv -NoTypeInformation -Delimiter ";")
        if ($CsvLines.Count -gt 1) {
            Add-Content -LiteralPath $RegistryPath -Value $CsvLines[1] -Encoding UTF8
            $RegistryWritten = $true
        }

    }
    catch {

        $Failed++

        $ErrorMessage = $_.Exception.Message
        $FileError = $ErrorMessage
        $Status = "FAILED"

        if (
            ![string]::IsNullOrWhiteSpace($OutputFile) -and
            (Test-Path -LiteralPath $OutputFile -PathType Leaf) -and
            ([System.IO.Path]::GetFullPath($OutputFile) -ne [System.IO.Path]::GetFullPath($File.FullName))
        ) {
            Remove-Item -LiteralPath $OutputFile -Force -ErrorAction SilentlyContinue
        }

        Write-WorkerLog `
            -Worker $Worker `
            -Level WARN `
            -Message `
                "Business processing failed: $($File.FullName)"

        Write-WorkerError `
            -Worker $Worker `
            -Message `
                "File=$($File.FullName) | RecordID=$RecordID | Error=$ErrorMessage"

        try {

            if (
                Test-Path `
                    -LiteralPath $File.FullName
            ) {

                $MovedPath = Move-WithRecord `
                    -SourcePath $File.FullName `
                    -DestinationDirectory $ReviewFailedPath
                $OutputFile = $MovedPath
            }

        }
        catch {

            Write-WorkerError `
                -Worker $Worker `
                -Message `
                    "Unable to quarantine failed file for review: $($_.Exception.Message)"
        }

        Write-WorkerIntervention `
            -Worker $Worker `
            -Message `
                "VIDEO_COMPRESS_FILE_FAILURE | File=$($File.FullName)"
    }

    if (-not $RegistryWritten) {
        try {
            $FallbackEntry = [pscustomobject][ordered]@{
                RecordID = $RecordID
                CompressID = ([guid]::NewGuid()).ToString()
                Date = [datetime]::UtcNow.ToString("yyyy-MM-dd HH:mm:ss")
                FileName = $File.Name
                FullPath = $OutputFile
                SHA256 = ""
                SizeMB = 0
                Duration = 0
                NbFrames = 0
                FPS = 0
                VideoCodec = ""
                AudioCodec = ""
                Bitrate = 0
                Width = 0
                Height = 0
                RatioPercent = 0
                DurationLossPercent = 0
                IntegrityCheck = "ERROR"
                Valid = $false
                Status = "FAILED"
                Note = if ($FileError) { [string]$FileError } else { "WORKER_FILE_FAILURE" }
            }
            $FallbackCsv = @($FallbackEntry | ConvertTo-Csv -NoTypeInformation -Delimiter ";")
            if ($FallbackCsv.Count -gt 1) {
                Add-Content -LiteralPath $RegistryPath -Value $FallbackCsv[1] -Encoding UTF8
                $RegistryWritten = $true
            }
        }
        catch {
            Write-WorkerError -Worker $Worker -Message "REGISTRY_WRITE_FAILED | RecordID=$RecordID | $($_.Exception.Message)"
        }
    }

    $SignalMeta = if ($CompressedMeta) { $CompressedMeta } else { $OriginalMeta }
    $SignalFrameCount = $null
    try { if ($SignalMeta -and $null -ne $SignalMeta.NbFrames) { $SignalFrameCount = [long]$SignalMeta.NbFrames } } catch { }
    $SignalMetadata = @{
        size_mb = if ($SignalMeta) { $SignalMeta.SizeMB } else { $null }
        duration_seconds = if ($SignalMeta) { $SignalMeta.Duration } else { $null }
        frame_count = $SignalFrameCount
        resolution = if ($SignalMeta -and $SignalMeta.Width -and $SignalMeta.Height) { @{ width = $SignalMeta.Width; height = $SignalMeta.Height } } else { $null }
        video_codec = if ($SignalMeta) { $SignalMeta.VideoCodec } else { $null }
        audio_codec = if ($SignalMeta) { $SignalMeta.AudioCodec } else { $null }
        frame_rate = if ($SignalMeta) { $SignalMeta.FPS } else { $null }
        bitrate_kbps = if ($SignalMeta) { [math]::Round(([double]$SignalMeta.Bitrate / 1000), 2) } else { $null }
        sha256 = if ($SignalMeta) { $SignalMeta.SHA256 } else { $null }
    }
    [void]$StageRecords.Add([ordered]@{
        file = $File.Name; source = $File.FullName; destination = $OutputFile
        outcome = $Status; error = $FileError; record_id = $RecordID
        metadata = $SignalMetadata
        operation = @{ ratio_percent = $Ratio; duration_loss_percent = $DurationLoss; integrity_check = $IntegrityCheck; valid = $Valid; note = $Note }
    })
}

# ============================================================
# BUSINESS RESULT
# ============================================================

if (
    $Failed -eq 0 -and
    $Success -gt 0
) {

    $BusinessResult = "SUCCESS"

}
elseif (
    $Success -gt 0 -and
    $Failed -gt 0
) {

    $BusinessResult = "PARTIAL"

}
elseif (
    $Skipped -gt 0 -and
    $Failed -eq 0 -and
    $Success -eq 0
) {

    $BusinessResult = "SKIPPED"

}
else {

    $BusinessResult = "FAILED"
}

# ============================================================
# COMPLETE WORKER
# ============================================================

Complete-Worker `
    -Worker $Worker `
    -Result $BusinessResult `
    -Data @{
        processed = $Processed
        success   = $Success
        failed    = $Failed
        skipped   = $Skipped
        records   = @($StageRecords.ToArray())

        paths = @{
            input    = $InputPath
            output   = $OutputPath
            review_failed = $ReviewFailedPath
            skip     = $SkipPath
            registry = $RegistryPath
            signal   = $SignalPath
        }
    }

exit 0
'@

    $videodiscovery = @'

# ============================================================
# KAYA PERSONAL OS
# MEDIA SERVICE - VIDEO DISCOVERY WORKER
# ============================================================

[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [string]$RootPath = "",

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 1000)]
    [int]$BatchSize = 8,

    [Parameter(Mandatory = $false)]
    [string]$PersonalOSRoot = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues["Out-File:Encoding"] = "utf8"

$WorkerName = "video.discovery"

# ============================================================
# LOAD COMMON RUNTIME
# ============================================================

$PersonalOSRootFromScript = Split-Path -Parent (
    Split-Path -Parent (
        Split-Path -Parent $PSScriptRoot
    )
)

$WorkerRuntimePath = Join-Path `
    $PersonalOSRootFromScript `
    "SYSTEM\constitution\worker.runtime.ps1"

$WorkerRuntimePath = [System.IO.Path]::GetFullPath(
    $WorkerRuntimePath
)

if (-not (
    Test-Path -LiteralPath $WorkerRuntimePath -PathType Leaf
)) {
    throw "WORKER_RUNTIME_NOT_FOUND: $WorkerRuntimePath"
}

. $WorkerRuntimePath

if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {
    throw "NEXUS_CONTEXT_PATH is not configured."
}

$Context = Resolve-NexusContext
$KayaRoot = Resolve-KayaRoot -Context $Context

if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
    $PersonalOSRoot = Resolve-PersonalOSRoot -KayaRoot $KayaRoot
}

if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
    throw "PERSONAL_OS_ROOT_RESOLUTION_FAILED"
}

$PersonalOSRoot = [System.IO.Path]::GetFullPath($PersonalOSRoot)

# ============================================================
# INITIALIZE COMMON WORKER RUNTIME
# ============================================================

$Worker = Initialize-WorkerRuntime `
    -Worker $WorkerName `
    -PersonalOSRoot $PersonalOSRoot

$Paths = $Worker.Paths

# ============================================================
# MEDIA PATHS
# ============================================================

$MediaDataRoot = Join-Path $PersonalOSRoot "DATA\media"
$SignalDir = Join-Path $MediaDataRoot "signals"
$MetaDir = Join-Path $MediaDataRoot "meta"

$WorkspaceRoot = Join-Path $PersonalOSRoot "WORKSPACES\media"
$ImportDir = Join-Path $WorkspaceRoot "input"

$CursorFile = Join-Path $MetaDir "video.discovery.cursor.json"
$SignalPath = Join-Path $SignalDir "video_discovery.done"

# ============================================================
# DIRECTORY INITIALIZATION
# ============================================================

Ensure-WorkerDirectories `
    -Paths $Paths `
    -AdditionalPaths @(
        $MediaDataRoot
        $SignalDir
        $MetaDir
        $WorkspaceRoot
        $ImportDir
    )

# ============================================================
# VIDEO EXTENSIONS
# ============================================================

$VideoExtensions = @(
    ".mp4", ".mkv", ".mov", ".avi", ".webm",
    ".flv", ".wmv", ".3gp", ".3gpp", ".3g2",
    ".m4v", ".ts", ".mts", ".m2ts", ".m2v",
    ".mpeg", ".mpg", ".vob", ".ogv", ".drc",
    ".f4v", ".rm", ".rmvb", ".asf", ".divx",
    ".mxf", ".nut", ".dv", ".dif",
    ".h264", ".h265", ".hevc", ".vp9", ".av1",
    ".yuv", ".roq"
)

# ============================================================
# PATH HELPERS
# ============================================================

function Get-NormalizedPath {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    $Full = [System.IO.Path]::GetFullPath($Path)

    return $Full.TrimEnd(
        [System.IO.Path]::DirectorySeparatorChar,
        [System.IO.Path]::AltDirectorySeparatorChar
    )
}

function Test-PathWithin {
    param(
        [Parameter(Mandatory)]
        [string]$Path,

        [Parameter(Mandatory)]
        [string]$Parent
    )

    $NormalizedPath = Get-NormalizedPath -Path $Path
    $NormalizedParent = Get-NormalizedPath -Path $Parent

    if ([string]::Equals(
        $NormalizedPath,
        $NormalizedParent,
        [System.StringComparison]::OrdinalIgnoreCase
    )) {
        return $true
    }

    $ParentPrefix = $NormalizedParent +
        [System.IO.Path]::DirectorySeparatorChar

    return $NormalizedPath.StartsWith(
        $ParentPrefix,
        [System.StringComparison]::OrdinalIgnoreCase
    )
}

# ============================================================
# VIDEO VALIDATION
# ============================================================

function Test-VideoFile {
    param(
        [Parameter(Mandatory)]
        [System.IO.FileInfo]$File
    )

    if ($File.Name.EndsWith(
        ".d.ts",
        [System.StringComparison]::OrdinalIgnoreCase
    )) {
        return $false
    }

    if ($File.Name.EndsWith(
        ".recordid",
        [System.StringComparison]::OrdinalIgnoreCase
    )) {
        return $false
    }

    $Extension = $File.Extension.ToLowerInvariant()

    return $VideoExtensions -contains $Extension
}

# ============================================================
# SOURCE SAFETY
# ============================================================

function Test-SourceAllowed {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if ([string]::IsNullOrWhiteSpace($Path)) {
        return $false
    }

    try {
        $Resolved = (
            Resolve-Path -LiteralPath $Path -ErrorAction Stop
        ).Path

        $Resolved = Get-NormalizedPath -Path $Resolved
    }
    catch {
        return $false
    }

    # Never scan or import files from the Personal OS itself.
    if (Test-PathWithin -Path $Resolved -Parent $PersonalOSRoot) {
        return $false
    }

    # Explicitly protect the destination workspace.
    if (Test-PathWithin -Path $Resolved -Parent $ImportDir) {
        return $false
    }

    return $true
}

# ============================================================
# SOURCE DISCOVERY
# ============================================================

function Get-SourceRoots {
    $Sources = @()

    # Explicit root for testing.
    if (-not [string]::IsNullOrWhiteSpace($RootPath)) {
        if (-not (
            Test-Path -LiteralPath $RootPath -PathType Container
        )) {
            throw "DISCOVERY_ROOT_NOT_FOUND: $RootPath"
        }

        $ResolvedRoot = (
            Resolve-Path -LiteralPath $RootPath -ErrorAction Stop
        ).Path

        if (-not (Test-SourceAllowed -Path $ResolvedRoot)) {
            throw "DISCOVERY_ROOT_REJECTED: $ResolvedRoot"
        }

        Write-WorkerLog `
            -Worker $WorkerName `
            -Message "Explicit discovery root: $ResolvedRoot"

        return @($ResolvedRoot)
    }

    Write-WorkerLog `
        -Worker $WorkerName `
        -Message "Automatic USB/removable discovery started."

    # Removable logical disks (DriveType 2).
    try {
        $LogicalDisks = @(
            Get-CimInstance `
                -ClassName Win32_LogicalDisk `
                -Filter "DriveType = 2" `
                -ErrorAction Stop
        )

        foreach ($Disk in $LogicalDisks) {
            if ([string]::IsNullOrWhiteSpace($Disk.DeviceID)) {
                continue
            }

            $DriveRoot = "$($Disk.DeviceID)\"

            if (
                (Test-Path -LiteralPath $DriveRoot -PathType Container) -and
                (Test-SourceAllowed -Path $DriveRoot)
            ) {
                $Sources += $DriveRoot
            }
        }
    }
    catch {
        Write-WorkerIntervention `
            -Worker $WorkerName `
            -Message "Removable disk query failed: $($_.Exception.Message)"
    }

    # USB disks sometimes appear as fixed disks (DriveType 3).
    try {
        $UsbDisks = @(
            Get-CimInstance `
                -ClassName Win32_DiskDrive `
                -Filter "InterfaceType = 'USB'" `
                -ErrorAction Stop
        )

        foreach ($UsbDisk in $UsbDisks) {
            try {
                $Partitions = @(
                    Get-CimAssociatedInstance `
                        -InputObject $UsbDisk `
                        -ResultClassName Win32_DiskPartition `
                        -ErrorAction Stop
                )

                foreach ($Partition in $Partitions) {
                    $Volumes = @(
                        Get-CimAssociatedInstance `
                            -InputObject $Partition `
                            -ResultClassName Win32_LogicalDisk `
                            -ErrorAction Stop
                    )

                    foreach ($Volume in $Volumes) {
                        if ([string]::IsNullOrWhiteSpace($Volume.DeviceID)) {
                            continue
                        }

                        $DriveRoot = "$($Volume.DeviceID)\"

                        if (
                            (Test-Path -LiteralPath $DriveRoot -PathType Container) -and
                            (Test-SourceAllowed -Path $DriveRoot)
                        ) {
                            $Sources += $DriveRoot
                        }
                    }
                }
            }
            catch {
                Write-WorkerIntervention `
                    -Worker $WorkerName `
                    -Message "USB volume resolution failed: $($_.Exception.Message)"
            }
        }
    }
    catch {
        Write-WorkerIntervention `
            -Worker $WorkerName `
            -Message "USB disk query failed: $($_.Exception.Message)"
    }

    $UniqueSources = @(
        $Sources |
        ForEach-Object {
            try {
                (Resolve-Path -LiteralPath $_ -ErrorAction Stop).Path
            }
            catch {
                $null
            }
        } |
        Where-Object { -not [string]::IsNullOrWhiteSpace($_) } |
        Sort-Object -Unique
    )

    foreach ($Source in $UniqueSources) {
        Write-WorkerLog `
            -Worker $WorkerName `
            -Message "SOURCE_ROOT=$Source"
    }

    Write-WorkerLog `
        -Worker $WorkerName `
        -Message "Source roots discovered: $($UniqueSources.Count)"

    return $UniqueSources
}

# ============================================================
# UNIQUE DESTINATION
# ============================================================

function Get-AvailableDestination {
    param(
        [Parameter(Mandatory)]
        [string]$FileName
    )

    $Candidate = Join-Path $ImportDir $FileName

    if (-not (Test-Path -LiteralPath $Candidate)) {
        return $Candidate
    }

    $BaseName = [System.IO.Path]::GetFileNameWithoutExtension($FileName)
    $Extension = [System.IO.Path]::GetExtension($FileName)

    do {
        $Suffix = [guid]::NewGuid().ToString("N").Substring(0, 10)
        $NewName = "$BaseName-$Suffix$Extension"
        $Candidate = Join-Path $ImportDir $NewName
    } while (Test-Path -LiteralPath $Candidate)

    return $Candidate
}

# ============================================================
# SAFE IMPORT
# ============================================================

function Import-VideoSafely {
    param(
        [Parameter(Mandatory)]
        [System.IO.FileInfo]$File
    )

    $SourcePath = $File.FullName

    if (-not (Test-Path -LiteralPath $SourcePath -PathType Leaf)) {
        throw "SOURCE_FILE_NOT_FOUND: $SourcePath"
    }

    $FreshSource = Get-Item -LiteralPath $SourcePath -ErrorAction Stop

    if (-not (Test-VideoFile -File $FreshSource)) {
        throw "SOURCE_FILE_REJECTED: $SourcePath"
    }

    if (Test-PathWithin -Path $SourcePath -Parent $PersonalOSRoot) {
        throw "SOURCE_INSIDE_PERSONAL_OS: $SourcePath"
    }

    $SourceLength = [long]$FreshSource.Length
    $SourceHash = (
        Get-FileHash -LiteralPath $SourcePath -Algorithm SHA256 -ErrorAction Stop
    ).Hash

    $Destination = Get-AvailableDestination -FileName $FreshSource.Name
    $TempPath = "$Destination.$([guid]::NewGuid().ToString('N')).importing"

    try {
        # Phase 1: copy to a temporary file. Keep source untouched.
        Copy-Item `
            -LiteralPath $SourcePath `
            -Destination $TempPath `
            -ErrorAction Stop

        if (-not (Test-Path -LiteralPath $TempPath -PathType Leaf)) {
            throw "TEMP_COPY_NOT_CREATED"
        }

        $TempItem = Get-Item -LiteralPath $TempPath -ErrorAction Stop

        if ([long]$TempItem.Length -ne $SourceLength) {
            throw "TEMP_COPY_SIZE_MISMATCH"
        }

        $TempHash = (
            Get-FileHash -LiteralPath $TempPath -Algorithm SHA256 -ErrorAction Stop
        ).Hash

        if ($TempHash -ne $SourceHash) {
            throw "TEMP_COPY_HASH_MISMATCH"
        }

        # Phase 2: promote verified temporary copy to final name.
        Move-Item `
            -LiteralPath $TempPath `
            -Destination $Destination `
            -ErrorAction Stop

        if (-not (Test-Path -LiteralPath $Destination -PathType Leaf)) {
            throw "FINAL_DESTINATION_NOT_CREATED"
        }

        $FinalItem = Get-Item -LiteralPath $Destination -ErrorAction Stop

        if ([long]$FinalItem.Length -ne $SourceLength) {
            throw "FINAL_DESTINATION_SIZE_MISMATCH"
        }

        $FinalHash = (
            Get-FileHash -LiteralPath $Destination -Algorithm SHA256 -ErrorAction Stop
        ).Hash

        if ($FinalHash -ne $SourceHash) {
            throw "FINAL_DESTINATION_HASH_MISMATCH"
        }

        # Phase 3: source is removed only after final verification.
        # Recheck source to avoid deleting a file changed during import.
        if (-not (Test-Path -LiteralPath $SourcePath -PathType Leaf)) {
            throw "SOURCE_DISAPPEARED_BEFORE_CLEANUP"
        }

        $CurrentSource = Get-Item -LiteralPath $SourcePath -ErrorAction Stop

        if ([long]$CurrentSource.Length -ne $SourceLength) {
            throw "SOURCE_CHANGED_DURING_IMPORT"
        }

        $CurrentSourceHash = (
            Get-FileHash -LiteralPath $SourcePath -Algorithm SHA256 -ErrorAction Stop
        ).Hash

        if ($CurrentSourceHash -ne $SourceHash) {
            throw "SOURCE_HASH_CHANGED_DURING_IMPORT"
        }

        Remove-Item -LiteralPath $SourcePath -Force -ErrorAction Stop

        if (Test-Path -LiteralPath $SourcePath) {
            throw "SOURCE_CLEANUP_FAILED"
        }

        return [pscustomobject]@{
            Source      = $SourcePath
            Destination = $Destination
            Size        = $SourceLength
            Extension   = $FreshSource.Extension
            SHA256      = $SourceHash
            Verified    = $true
            SourceRemoved = $true
        }
    }
    catch {
        $ImportError = $_.Exception.Message

        # Never delete the source in this cleanup block.
        # If final destination exists, leave it for inspection.
        # Only remove an incomplete temporary file.
        if (Test-Path -LiteralPath $TempPath -PathType Leaf) {
            try {
                Remove-Item -LiteralPath $TempPath -Force -ErrorAction Stop
            }
            catch {
                Write-WorkerIntervention `
                    -Worker $WorkerName `
                    -Message "Temporary import cleanup failed: $TempPath"
            }
        }

        throw "SAFE_IMPORT_FAILED: $ImportError"
    }
}

# ============================================================
# START / STATE
# ============================================================

$StartedAt = Get-Date

$Processed = 0
$Imported = 0
$Failed = 0
$Skipped = 0

$StageRecords = New-Object System.Collections.ArrayList

Write-WorkerLog `
    -Worker $WorkerName `
    -Message "Video Discovery started."

Write-WorkerLog `
    -Worker $WorkerName `
    -Message "PersonalOSRoot=$PersonalOSRoot"

Write-WorkerLog `
    -Worker $WorkerName `
    -Message "ImportDir=$ImportDir"

Write-WorkerLog `
    -Worker $WorkerName `
    -Message "BatchSize=$BatchSize"

Write-WorkerLog `
    -Worker $WorkerName `
    -Message "SourceMode=$(if ([string]::IsNullOrWhiteSpace($RootPath)) { 'AUTOMATIC_USB' } else { 'EXPLICIT' })"

# ============================================================
# MAIN EXECUTION
# ============================================================

try {
    if (-not (Test-Path -LiteralPath $PersonalOSRoot -PathType Container)) {
        throw "PERSONAL_OS_ROOT_NOT_FOUND: $PersonalOSRoot"
    }

    if (-not (Test-Path -LiteralPath $ImportDir -PathType Container)) {
        throw "MEDIA_INPUT_WORKSPACE_NOT_FOUND: $ImportDir"
    }

    # Load existing cursor for diagnostics.
    $CursorLastSource = $null
    $CursorLastFile = $null

    if (Test-Path -LiteralPath $CursorFile -PathType Leaf) {
        try {
            $Cursor = Read-WorkerJson -Path $CursorFile

            if ($Cursor -and $Cursor.PSObject.Properties["last_source"]) {
                $CursorLastSource = [string]$Cursor.last_source
            }

            if ($Cursor -and $Cursor.PSObject.Properties["last_file"]) {
                $CursorLastFile = [string]$Cursor.last_file
            }
        }
        catch {
            Write-WorkerIntervention `
                -Worker $WorkerName `
                -Message "Cursor unreadable; starting a fresh scan."
        }
    }

    $SourceRoots = @(Get-SourceRoots)

    if ($SourceRoots.Count -eq 0) {
        Write-WorkerLog `
            -Worker $WorkerName `
            -Message "No USB/removable source drives detected." `
            -Level "WARN"

        Complete-Worker `
            -Worker $WorkerName `
            -SignalPath $SignalPath `
            -ExecutionState "COMPLETED" `
            -Result "EMPTY" `
            -Processed 0 `
            -Success 0 `
            -Failed 0 `
            -Extra @{
                service = "media"
                stage = "discovery"
                source_mode = if ([string]::IsNullOrWhiteSpace($RootPath)) {
                    "automatic-usb"
                } else {
                    "explicit"
                }
                source_roots = @()
                workspace = $ImportDir
                imported = 0
                records = @()
                cursor = $CursorFile
                batch_size = $BatchSize
            }

        exit 0
    }

    :SourceLoop foreach ($SourceRoot in $SourceRoots) {
        if ($Processed -ge $BatchSize) {
            break
        }

        if (-not (Test-SourceAllowed -Path $SourceRoot)) {
            Write-WorkerIntervention `
                -Worker $WorkerName `
                -Message "Source rejected by safety policy: $SourceRoot"
            continue
        }

        Write-WorkerLog `
            -Worker $WorkerName `
            -Message "Scanning source: $SourceRoot"

        try {
            $Directories = @(
                Get-Item -LiteralPath $SourceRoot -ErrorAction Stop
            )

            $Directories += @(
                Get-ChildItem `
                    -LiteralPath $SourceRoot `
                    -Directory `
                    -Recurse `
                    -ErrorAction SilentlyContinue
            )
        }
        catch {
            $Failed++
            [void]$StageRecords.Add([ordered]@{
                file = $null; source = $SourceRoot; destination = $null
                outcome = "FAILED"; error = $_.Exception.Message; record_id = $null
                metadata = $null; operation = @{ phase = "source_enumeration" }
            })

            Write-WorkerIntervention `
                -Worker $WorkerName `
                -Message "Unable to enumerate source: $SourceRoot"
            continue
        }

        $Directories = @(
            $Directories |
            Sort-Object FullName -Unique
        )

        foreach ($Directory in $Directories) {
            if ($Processed -ge $BatchSize) {
                break SourceLoop
            }

            $Files = @()

            try {
                $Files = @(
                    Get-ChildItem `
                        -LiteralPath $Directory.FullName `
                        -File `
                        -ErrorAction SilentlyContinue |
                    Where-Object {
                        Test-VideoFile -File $_
                    } |
                    Sort-Object FullName
                )
            }
            catch {
                Write-WorkerIntervention `
                    -Worker $WorkerName `
                    -Message "Unable to enumerate directory: $($Directory.FullName)"
                continue
            }

            foreach ($File in $Files) {
                if ($Processed -ge $BatchSize) {
                    break SourceLoop
                }

                # Count each eligible candidate, including failed attempts.
                $Processed++

                try {
                    $ImportResult = Import-VideoSafely -File $File

                    $Imported++

                    [void]$StageRecords.Add([ordered]@{
                        file = [System.IO.Path]::GetFileName($ImportResult.Destination)
                        source = $ImportResult.Source
                        destination = $ImportResult.Destination
                        outcome = "SUCCESS"
                        error = $null
                        record_id = $null
                        metadata = @{ size_bytes = $ImportResult.Size; extension = $ImportResult.Extension; sha256 = $ImportResult.SHA256 }
                        operation = @{ verified = [bool]$ImportResult.Verified; source_removed = [bool]$ImportResult.SourceRemoved }
                    })

                    Write-WorkerLog `
                        -Worker $WorkerName `
                        -Message "IMPORTED_VERIFIED: $($ImportResult.Destination)" `
                        -Level "SUCCESS"
                }
                catch {
                    $Failed++

                    [void]$StageRecords.Add([ordered]@{
                        file = $File.Name; source = $File.FullName; destination = $null
                        outcome = "FAILED"; error = $_.Exception.Message; record_id = $null
                        metadata = @{ size_bytes = $File.Length; extension = $File.Extension }
                        operation = @{ verified = $false; source_removed = $false }
                    })

                    Write-WorkerIntervention `
                        -Worker $WorkerName `
                        -Message "Import failed; source preservation was prioritized: $($File.FullName) | $($_.Exception.Message)"
                }

                # Save progress cursor.
                try {
                    $CursorState = [ordered]@{
                        worker = $WorkerName
                        last_source = $SourceRoot
                        last_path = $Directory.FullName
                        last_file = $File.FullName
                        updated_at = (Get-Date).ToString("o")
                    }

                    Write-WorkerJson `
                        -Path $CursorFile `
                        -Data $CursorState `
                        -Depth 10
                }
                catch {
                    Write-WorkerIntervention `
                        -Worker $WorkerName `
                        -Message "Cursor update failed: $($_.Exception.Message)"
                }
            }
        }
    }

    # ========================================================
    # BUSINESS RESULT
    # ========================================================

    $Result = "SUCCESS"

    if ($Failed -gt 0 -and $Imported -eq 0) {
        $Result = "FAILED"
    }
    elseif ($Failed -gt 0) {
        $Result = "PARTIAL"
    }
    elseif ($Imported -eq 0) {
        $Result = "EMPTY"
    }

    # ========================================================
    # COMPLETION SIGNAL
    # ========================================================

    Complete-Worker `
        -Worker $WorkerName `
        -SignalPath $SignalPath `
        -ExecutionState "COMPLETED" `
        -Result $Result `
        -Processed $Processed `
        -Success $Imported `
        -Failed $Failed `
        -Extra @{
            service = "media"
            stage = "discovery"
            source_mode = if ([string]::IsNullOrWhiteSpace($RootPath)) {
                "automatic-usb"
            } else {
                "explicit"
            }
            source_roots = @($SourceRoots)
            workspace = $ImportDir
            imported = $Imported
            records = @($StageRecords.ToArray())
            cursor = $CursorFile
            batch_size = $BatchSize
            started_at = $StartedAt.ToString("o")
            completed_at = (Get-Date).ToString("o")
        }

    Write-WorkerLog `
        -Worker $WorkerName `
        -Message "Processed=$Processed Imported=$Imported Failed=$Failed"

    Write-WorkerLog `
        -Worker $WorkerName `
        -Message "Video Discovery completed. Result=$Result"

    if ($Result -eq "PARTIAL" -or $Result -eq "FAILED") {
        Write-WorkerIntervention `
            -Worker $WorkerName `
            -Message "Discovery result=$Result; imported=$Imported; failed=$Failed"
    }

    exit 0
}
catch {
    $FatalMessage = $_.Exception.Message

    Write-WorkerError `
        -Worker $WorkerName `
        -Message "DISCOVERY_EXECUTION_FAILED: $FatalMessage"

    Fail-WorkerExecution `
        -Worker $WorkerName `
        -SignalPath $SignalPath `
        -ErrorMessage $FatalMessage `
        -Extra @{
            service = "media"
            stage = "discovery"
            workspace = $ImportDir
            cursor = $CursorFile
            processed = $Processed
            imported = $Imported
            failed = $Failed
            records = @($StageRecords.ToArray())
        }

    exit 1
}
'@

    $videodistribution = @'
# ============================================================
# KAYA PERSONAL OS — VIDEO DISTRIBUTION WORKER
# ============================================================

[CmdletBinding()]
param (
    [string]$InputPath      = "",
    [string]$RegistryPath   = "",
    [string]$PersonalOSRoot = ""
)

# ============================================================
# BASIC PROCESS CONFIGURATION
# ============================================================

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues['Out-File:Encoding'] = 'utf8'

$ErrorActionPreference = "Stop"


# ============================================================
# LOCATE COMMON RUNTIME
# ============================================================

$ScriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

$PersonalOSRootFromWorker = Split-Path `
    -Parent `
    (Split-Path `
        -Parent `
        (Split-Path `
            -Parent `
            $ScriptRoot))

$WorkerRuntime = Join-Path `
    $PersonalOSRootFromWorker `
    "SYSTEM\constitution\worker.runtime.ps1"

if (-not (Test-Path -LiteralPath $WorkerRuntime -PathType Leaf)) {

    Write-Error `
        "KAYA worker runtime not found: $WorkerRuntime"

    exit 1
}

# ============================================================
# LOAD COMMON RUNTIME
# ============================================================

. $WorkerRuntime

# ============================================================
# RESOLVE NEXUS CONTEXT
# ============================================================

try {

    $Context = Resolve-NexusContext

    $KayaRoot = Resolve-KayaRoot `
        -Context $Context

    if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {

        $PersonalOSRoot = Resolve-PersonalOSRoot `
            -KayaRoot $KayaRoot
    }

}
catch {

    $Message = $_.Exception.Message

    Write-Error `
        "Unable to initialize KAYA context: $Message"

    exit 1
}

# ============================================================
# INITIALIZE WORKER RUNTIME
# ============================================================

$Worker = Initialize-WorkerRuntime `
    -Worker "video.distribution" `
    -Service "media" `
    -Stage "distribution" `
    -PersonalOSRoot $PersonalOSRoot

# ============================================================
# COMMON PATH RESOLUTION
# ============================================================

$Paths = $Worker.Paths

$WorkspaceRoot = Join-Path `
    $PersonalOSRoot `
    "WORKSPACES\media"

$DefaultInput = Join-Path `
    $WorkspaceRoot `
    "input"

$CompressDir = Join-Path `
    $WorkspaceRoot `
    "compress"

$RepairDir = Join-Path `
    $WorkspaceRoot `
    "repair"

$ReviewDir = Join-Path `
    $WorkspaceRoot `
    "review"

$SkippedDir = Join-Path `
    $WorkspaceRoot `
    "skip"

$SpeedDir = Join-Path `
    $WorkspaceRoot `
    "speed"

$DataRoot = Join-Path `
    $PersonalOSRoot `
    "DATA\media"

$RegistryRoot = Join-Path `
    $DataRoot `
    "registry"

$DefaultRegistryPath = Join-Path `
    $RegistryRoot `
    "video.registry.csv"

$SignalRoot = Join-Path `
    $DataRoot `
    "signals"

$SignalPath = Join-Path `
    $SignalRoot `
    "video_distribution.done"

# ============================================================
# INPUT RESOLUTION
# ============================================================

if ([string]::IsNullOrWhiteSpace($InputPath)) {

    $InputPath = $DefaultInput
}

if ([string]::IsNullOrWhiteSpace($RegistryPath)) {

    $RegistryPath = $DefaultRegistryPath
}

# ============================================================
# REQUIRED DIRECTORIES
# ============================================================

$Directories = @(
    $WorkspaceRoot
    $InputPath
    $CompressDir
    $RepairDir
    $ReviewDir
    $SkippedDir
    $SpeedDir
    $DataRoot
    $RegistryRoot
    $SignalRoot
)

Ensure-WorkerDirectories `
    -Paths $Directories

# ============================================================
# START
# ============================================================

Write-WorkerLog `
    -Worker $Worker `
    -Message "=== VIDEO DISTRIBUTION STARTED ==="

Write-WorkerLog `
    -Worker $Worker `
    -Message "Personal OS: $PersonalOSRoot"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Input: $InputPath"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Registry: $RegistryPath"

# ============================================================
# VALIDATION
# ============================================================

try {

    if (-not (
        Test-Path `
            -LiteralPath $InputPath `
            -PathType Container
    )) {

        throw `
            "Input workspace does not exist: $InputPath"
    }

    if (-not (
        Test-Path `
            -LiteralPath $RegistryPath `
            -PathType Leaf
    )) {

        throw `
            "Video registry not found: $RegistryPath"
    }

}
catch {

    $Message = $_.Exception.Message

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message

    exit 1
}

# ============================================================
# LOAD REGISTRY
# ============================================================

try {

    $FirstLine = Get-Content `
        -LiteralPath $RegistryPath `
        -First 1 `
        -ErrorAction Stop

    if ($FirstLine -match ";") {

        $Rows = Import-Csv `
            -LiteralPath $RegistryPath `
            -Delimiter ";" `
            -ErrorAction Stop
    }
    else {

        $Rows = Import-Csv `
            -LiteralPath $RegistryPath `
            -ErrorAction Stop
    }

}
catch {

    $Message = (
        "Unable to load video registry: " +
        $_.Exception.Message
    )

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message

    exit 1
}

# ============================================================
# BUILD REGISTRY INDEX
# ============================================================

$RegistryIndex = @{}

foreach ($Row in @($Rows)) {

    if (
        $null -eq $Row.FileName -or
        [string]::IsNullOrWhiteSpace(
            [string]$Row.FileName
        )
    ) {

        continue
    }

    $FileNameKey = (
        [System.IO.Path]::GetFileName(
            ([string]$Row.FileName).Trim()
        )
    ).ToLowerInvariant()

    if ($FileNameKey) {

        $RegistryIndex[$FileNameKey] = $Row
    }
}

Write-WorkerLog `
    -Worker $Worker `
    -Message "Registry records loaded: $(@($Rows).Count)"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Registry index entries: $($RegistryIndex.Count)"

# ============================================================
# LOAD INPUT FILES
# ============================================================

$Videos = @(
    Get-ChildItem `
        -LiteralPath $InputPath `
        -File `
        -ErrorAction Stop |
    Where-Object {

        # Distribution only accepts real video formats.
        # .ts is intentionally excluded because companion
        # text/type files such as *.d.ts are not videos.

        $_.Extension.ToLowerInvariant() -in @(
            ".mp4"
            ".mkv"
            ".mov"
            ".avi"
            ".webm"
            ".flv"
            ".wmv"
            ".3gp"
            ".3gpp"
            ".3g2"
            ".m4v"
            ".mts"
            ".m2ts"
            ".m2v"
            ".mpeg"
            ".mpg"
            ".vob"
            ".ogv"
            ".drc"
            ".f4v"
            ".rm"
            ".rmvb"
            ".asf"
            ".divx"
            ".mxf"
            ".nut"
            ".dv"
            ".dif"
            ".h264"
            ".h265"
            ".hevc"
            ".vp9"
            ".av1"
        )
    }
)

Write-WorkerLog `
    -Worker $Worker `
    -Message "Video files detected: $($Videos.Count)"

# ============================================================
# EMPTY INPUT
# ============================================================

if ($Videos.Count -eq 0) {

    Write-WorkerLog `
        -Worker $Worker `
        -Message "No video files available for distribution."

    Complete-Worker `
        -Worker $Worker `
        -Result "EMPTY" `
        -Processed 0 `
        -Success 0 `
        -Failed 0 `
        -Skipped 0 `
        -ExtraData @{
            paths = @{
                input = $InputPath
                registry = $RegistryPath
                compress = $CompressDir
                repair = $RepairDir
                review = $ReviewDir
                skip = $SkippedDir
                speed = $SpeedDir
                signal = $SignalPath
            }
            records = @()
        }

    exit 0
}

# ============================================================
# COUNTERS
# ============================================================

$Processed = 0
$Success = 0
$Failed = 0
$Skipped = 0
$StageRecords = New-Object System.Collections.ArrayList

# ============================================================
# DISTRIBUTION LOOP
# ============================================================

try {

    foreach ($Video in $Videos) {

        $Processed++

        $FileName = $Video.Name

        $FileNameKey = (
            [System.IO.Path]::GetFileName(
                $FileName.Trim()
            )
        ).ToLowerInvariant()

        Write-WorkerLog `
            -Worker $Worker `
            -Message "Processing: $FileName"

        # ----------------------------------------------------
        # FIND REGISTRY RECORD
        # ----------------------------------------------------

        if (-not $RegistryIndex.ContainsKey(
            $FileNameKey
        )) {

            Write-WorkerLog `
                -Worker $Worker `
                -Level "WARN" `
                -Message "No registry rule found for: $FileName"

            Write-WorkerIntervention `
                -Worker $Worker `
                -Message `
                "Manual review required: no registry record for $FileName"

            $Skipped++
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $Video.FullName; destination = $null
                outcome = "SKIPPED"; error = "REGISTRY_RECORD_NOT_FOUND"; record_id = $null
                metadata = $null; operation = @{ decision = $null }
            })

            continue
        }

        $Row = $RegistryIndex[$FileNameKey]

        $Decision = (
            [string]$Row.FinalDecision
        ).Trim()

        $RecordID = (
            [string]$Row.RecordID
        ).Trim()

        # ----------------------------------------------------
        # RECORD VALIDATION
        # ----------------------------------------------------

        if ([string]::IsNullOrWhiteSpace($RecordID)) {

            Write-WorkerLog `
                -Worker $Worker `
                -Level "WARN" `
                -Message "Missing RecordID for: $FileName"

            Write-WorkerIntervention `
                -Worker $Worker `
                -Message `
                "Manual review required: missing RecordID for $FileName"

            $Failed++
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $Video.FullName; destination = $null
                outcome = "FAILED"; error = "RECORD_ID_MISSING"; record_id = $null
                metadata = $null; operation = @{ decision = $Decision }
            })

            continue
        }

        if ([string]::IsNullOrWhiteSpace($Decision)) {

            Write-WorkerLog `
                -Worker $Worker `
                -Level "WARN" `
                -Message "Missing FinalDecision for: $FileName"

            Write-WorkerIntervention `
                -Worker $Worker `
                -Message `
                "Manual review required: missing FinalDecision for $FileName"

            $Failed++
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $Video.FullName; destination = $null
                outcome = "FAILED"; error = "FINAL_DECISION_MISSING"; record_id = $RecordID
                metadata = $null; operation = @{ decision = $null }
            })

            continue
        }

        # ----------------------------------------------------
        # DECISION -> DESTINATION
        # ----------------------------------------------------

        $DestinationDir = $null

        switch ($Decision) {

            "SEND_TO_REPAIR" {

                $DestinationDir = $RepairDir
            }

            "SEND_TO_SPEED" {

                $DestinationDir = $SpeedDir
            }

            "SEND_TO_LIGHT_COMPRESS" {

                $DestinationDir = $CompressDir
            }

            "SEND_TO_COMPRESS" {

                $DestinationDir = $CompressDir
            }

            "SKIP_ALREADY_OPTIMAL" {

                $DestinationDir = $SkippedDir
            }

            "MANUAL_REVIEW_REQUIRED" {

                $DestinationDir = $ReviewDir
            }

            default {

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level "WARN" `
                    -Message `
                    "Unknown decision '$Decision' for $FileName"

                Write-WorkerIntervention `
                    -Worker $Worker `
                    -Message `
                    "Unknown FinalDecision '$Decision' for $FileName"

                $Failed++
                [void]$StageRecords.Add([ordered]@{
                    file = $FileName; source = $Video.FullName; destination = $null
                    outcome = "FAILED"; error = "UNKNOWN_DISTRIBUTION_DECISION:$Decision"; record_id = $RecordID
                    metadata = $null; operation = @{ decision = $Decision }
                })

                continue
            }
        }

        # ----------------------------------------------------
        # DESTINATION
        # ----------------------------------------------------

        $DestinationPath = Join-Path $DestinationDir $FileName
        if (Test-Path -LiteralPath $DestinationPath) {
            $BaseName = [System.IO.Path]::GetFileNameWithoutExtension($FileName)
            $Extension = [System.IO.Path]::GetExtension($FileName)
            $DestinationPath = Join-Path $DestinationDir ("{0}_{1}{2}" -f $BaseName, $RecordID.Substring(0, [Math]::Min(8, $RecordID.Length)), $Extension)
        }
        if (Test-Path -LiteralPath $DestinationPath) {
            $BaseName = [System.IO.Path]::GetFileNameWithoutExtension($FileName)
            $Extension = [System.IO.Path]::GetExtension($FileName)
            $DestinationPath = Join-Path $DestinationDir ("{0}_{1}{2}" -f $BaseName, [guid]::NewGuid().ToString("N").Substring(0,8), $Extension)
        }

        $RecordPath = "$DestinationPath.recordid"
        $SourceRecordPath = "$($Video.FullName).recordid"
        if (Test-Path -LiteralPath $SourceRecordPath -PathType Leaf) {
            $SourceRecordID = (Get-Content -LiteralPath $SourceRecordPath -Raw -ErrorAction Stop).Trim()
            if (-not [string]::IsNullOrWhiteSpace($SourceRecordID) -and $SourceRecordID -ne $RecordID) {
                throw "DISTRIBUTION_RECORD_ID_MISMATCH: registry=$RecordID sidecar=$SourceRecordID file=$($Video.FullName)"
            }
        }

        # ----------------------------------------------------
        # MOVE
        # ----------------------------------------------------

        try {
            $TempRecordPath = "$RecordPath.$([guid]::NewGuid().ToString('N')).tmp"
            [System.IO.File]::WriteAllText(
                $TempRecordPath,
                $RecordID,
                (New-Object System.Text.UTF8Encoding($false))
            )

            Move-Item `
                -LiteralPath $Video.FullName `
                -Destination $DestinationPath `
                -ErrorAction Stop

            Move-Item `
                -LiteralPath $TempRecordPath `
                -Destination $RecordPath `
                -ErrorAction Stop

            if (Test-Path -LiteralPath $SourceRecordPath -PathType Leaf) {
                Remove-Item -LiteralPath $SourceRecordPath -Force -ErrorAction Stop
            }

            Write-WorkerLog `
                -Worker $Worker `
                -Level "SUCCESS" `
                -Message (
                    "Moved: " +
                    "$FileName -> " +
                    "$DestinationDir | " +
                    "Decision=$Decision | " +
                    "RecordID=$RecordID"
                )

            $Success++
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $Video.FullName; destination = $DestinationPath
                outcome = "SUCCESS"; error = $null; record_id = $RecordID
                metadata = $null; operation = @{ decision = $Decision }
            })

        }
        catch {
            if (Test-Path -LiteralPath $TempRecordPath -PathType Leaf) {
                Remove-Item -LiteralPath $TempRecordPath -Force -ErrorAction SilentlyContinue
            }
            if ((Test-Path -LiteralPath $DestinationPath -PathType Leaf) -and
                -not (Test-Path -LiteralPath $Video.FullName -PathType Leaf)) {
                try {
                    Move-Item -LiteralPath $DestinationPath -Destination $Video.FullName -ErrorAction Stop
                    if (Test-Path -LiteralPath $RecordPath -PathType Leaf) {
                        Remove-Item -LiteralPath $RecordPath -Force -ErrorAction SilentlyContinue
                    }
                }
                catch {
                    Write-WorkerError -Worker $Worker -Message "DISTRIBUTION_ROLLBACK_FAILED | File=$FileName | $($_.Exception.Message)"
                }
            }

            $Message = (
                "MOVE FAILED: " +
                "$FileName | " +
                $_.Exception.Message
            )

            Write-WorkerLog `
                -Worker $Worker `
                -Level "WARN" `
                -Message $Message

            Write-WorkerIntervention `
                -Worker $Worker `
                -Message `
                "Distribution failed for $FileName | Decision=$Decision"

            $Failed++
            [void]$StageRecords.Add([ordered]@{
                file = $FileName; source = $Video.FullName; destination = $DestinationPath
                outcome = "FAILED"; error = $_.Exception.Message; record_id = $RecordID
                metadata = $null; operation = @{ decision = $Decision }
            })
        }
    }

}
catch {

    # ========================================================
    # TRUE EXECUTION FAILURE
    # ========================================================

    $Message = $_.Exception.Message

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message `
        -Extra @{
            processed = $Processed
            success = $Success
            failed = $Failed
            skipped = $Skipped
            records = @($StageRecords.ToArray())
        }

    exit 1
}

# ============================================================
# DETERMINE BUSINESS RESULT
# ============================================================

$BusinessResult = "SUCCESS"

if (
    $Failed -gt 0 -and
    $Success -eq 0
) {

    $BusinessResult = "FAILED"
}
elseif ($Failed -gt 0) {

    $BusinessResult = "PARTIAL"
}
elseif (
    $Skipped -gt 0 -and
    $Success -eq 0
) {

    $BusinessResult = "SKIPPED"
}

# ============================================================
# FINAL WORKER COMPLETION
# ============================================================

Complete-Worker `
    -Worker $Worker `
    -Result $BusinessResult `
    -Processed $Processed `
    -Success $Success `
    -Failed $Failed `
    -Data @{
        paths = @{
            skipped = $Skipped
            input = $InputPath
            registry = $RegistryPath
            compress = $CompressDir
            repair = $RepairDir
            review = $ReviewDir
            skip = $SkippedDir
            speed = $SpeedDir
            completed_at = (Get-Date).ToString("o")
        }
        records = @($StageRecords.ToArray())
    }

# ============================================================
# FINAL OPERATIONAL LOG
# ============================================================

Write-WorkerLog `
    -Worker $Worker `
    -Message "Processed: $Processed"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Success: $Success"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Failed: $Failed"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Skipped: $Skipped"

Write-WorkerLog `
    -Worker $Worker `
    -Level "SUCCESS" `
    -Message (
        "=== VIDEO DISTRIBUTION COMPLETED === " +
        "Result=$BusinessResult"
    )

# ============================================================
# PROCESS EXIT
# ============================================================

exit 0
'@

    $videorepair = @'
# ============================================================
# KAYA PERSONAL OS — VIDEO REPAIR WORKER
# ============================================================

[CmdletBinding()]
param (
    [string]$InputPath      = "",
    [string]$PersonalOSRoot = ""
)

# ============================================================
# PROCESS CONFIGURATION
# ============================================================

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues['Out-File:Encoding'] = 'utf8'

$ErrorActionPreference = "Stop"

# ============================================================
# SCRIPT / CONSTITUTION LOCATION
# ============================================================

$ScriptRoot = Split-Path `
    -Parent `
    $MyInvocation.MyCommand.Path

# Derive PERSONAL-OS root from:
# PERSONAL-OS\SERVICES\media\workers\video.repair.ps1
if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
    $PersonalOSRoot = Split-Path `
        -Parent `
        (Split-Path `
            -Parent `
            (Split-Path `
                -Parent `
                $ScriptRoot))
}

$WorkerRuntime = Join-Path `
    $PersonalOSRoot `
    "SYSTEM\constitution\worker.runtime.ps1"

# ============================================================
# LOAD COMMON RUNTIME
# ============================================================

if (-not (
    Test-Path `
        -LiteralPath $WorkerRuntime `
        -PathType Leaf
)) {

    Write-Error `
        "KAYA worker runtime not found: $WorkerRuntime"

    exit 1
}

. $WorkerRuntime

# ============================================================
# RESOLVE NEXUS CONTEXT
# ============================================================

try {

    $Context = Resolve-NexusContext

    $KayaRoot = Resolve-KayaRoot `
        -Context $Context

    if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {

        $PersonalOSRoot = Resolve-PersonalOSRoot `
            -KayaRoot $KayaRoot
    }

}
catch {

    Write-Error `
        "Unable to resolve KAYA context: $($_.Exception.Message)"

    exit 1
}

# ============================================================
# INITIALIZE COMMON WORKER RUNTIME
# ============================================================

# Use the same Initialize-WorkerRuntime parameter contract as video.compress.
$ContextPath = $env:NEXUS_CONTEXT_PATH

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    Write-Error "NEXUS_CONTEXT_PATH is not configured."
    exit 1
}

if (-not (Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    Write-Error "NEXUS context not found: $ContextPath"
    exit 1
}

$Worker = Initialize-WorkerRuntime `
    -Name "video.repair" `
    -Service "media" `
    -Stage "repair" `
    -ContextPath $ContextPath `
    -PersonalOSRoot $PersonalOSRoot

# ============================================================
# PERSONAL OS MEDIA PATHS
# ============================================================

$MediaRoot = Join-Path `
    $PersonalOSRoot `
    "WORKSPACES\media"

$DefaultInput = Join-Path `
    $MediaRoot `
    "repair"

$OutputRoot = Join-Path `
    $MediaRoot `
    "review"

$ReviewFailedRoot = Join-Path `
    $MediaRoot `
    "review\failed"

$SkippedRoot = Join-Path `
    $MediaRoot `
    "skip"

$DataRoot = Join-Path `
    $PersonalOSRoot `
    "DATA\media"

$SignalRoot = Join-Path `
    $DataRoot `
    "signals"

$RegistryRoot = Join-Path `
    $DataRoot `
    "registry"

$MetaRoot = Join-Path `
    $DataRoot `
    "meta"

$SignalPath = Join-Path `
    $SignalRoot `
    "video_repair.done"

$RegistryPath = Join-Path `
    $RegistryRoot `
    "video.repair.registry.csv"

# ============================================================
# INPUT RESOLUTION
# ============================================================

if ([string]::IsNullOrWhiteSpace($InputPath)) {

    $InputPath = $DefaultInput
}

# ============================================================
# DIRECTORY INITIALIZATION
# ============================================================

Ensure-WorkerDirectories `
    -Paths @(
        $MediaRoot
        $InputPath
        $OutputRoot
        $ReviewFailedRoot
        $SkippedRoot
        $DataRoot
        $SignalRoot
        $RegistryRoot
        $MetaRoot
    )

# ============================================================
# START
# ============================================================

Write-WorkerLog `
    -Worker $Worker `
    -Message "=== VIDEO REPAIR PIPELINE STARTED ==="

Write-WorkerLog `
    -Worker $Worker `
    -Message "Personal OS: $PersonalOSRoot"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Input: $InputPath"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Output: $OutputRoot"

# ============================================================
# INPUT VALIDATION
# ============================================================

try {

    if (-not (
        Test-Path `
            -LiteralPath $InputPath `
            -PathType Container
    )) {

        throw `
            "Repair input workspace does not exist: $InputPath"
    }

}
catch {

    $Message = $_.Exception.Message

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message

    exit 1
}

# ============================================================
# FFMPEG / FFPROBE
# ============================================================

$ffmpegCommand = Get-Command `
    ffmpeg `
    -ErrorAction SilentlyContinue

$ffprobeCommand = Get-Command `
    ffprobe `
    -ErrorAction SilentlyContinue

if (-not $ffmpegCommand) {

    $Message = "FFmpeg executable not found."

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message

    exit 1
}

if (-not $ffprobeCommand) {

    $Message = "FFprobe executable not found."

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message

    exit 1
}

$FFmpegPath = $ffmpegCommand.Source
$FFprobePath = $ffprobeCommand.Source

Write-WorkerLog `
    -Worker $Worker `
    -Message "FFmpeg: $FFmpegPath"

Write-WorkerLog `
    -Worker $Worker `
    -Message "FFprobe: $FFprobePath"

# ============================================================
# METHOD OUTPUT DIRECTORIES
# ============================================================

$MethodDirs = [ordered]@{

    "copy_remux" =
        Join-Path $OutputRoot "copy_remux"

    "full_reencode" =
        Join-Path $OutputRoot "full_reencode"

    "raw_salvage" =
        Join-Path $OutputRoot "raw_salvage"

    "deep_probe_salvage" =
        Join-Path $OutputRoot "deep_probe_salvage"

    "ultra_deep_salvage" =
        Join-Path $OutputRoot "ultra_deep_salvage"

    "segment_scan" =
        Join-Path $OutputRoot "segment_scan"
}

Ensure-WorkerDirectories `
    -Paths @($MethodDirs.Values)

# ============================================================
# VIDEO EXTENSIONS
# ============================================================

$VideoExtensions = @(
    ".mp4"
    ".mkv"
    ".mov"
    ".avi"
    ".webm"
    ".flv"
    ".wmv"
    ".3gp"
    ".3gpp"
    ".3g2"
    ".m4v"
    ".mts"
    ".m2ts"
    ".m2v"
    ".mpeg"
    ".mpg"
    ".vob"
    ".ogv"
    ".drc"
    ".f4v"
    ".rm"
    ".rmvb"
    ".asf"
    ".divx"
    ".mxf"
    ".nut"
    ".dv"
    ".dif"
    ".h264"
    ".h265"
    ".hevc"
    ".vp9"
    ".av1"
)

# ============================================================
# RECOVERY TRACKING
# ============================================================

$Recovered = @()

# ============================================================
# MOVE WITH RECORD ID
# ============================================================

function Move-WithID {
    param(
        [Parameter(Mandatory = $true)][string]$Video,
        [Parameter(Mandatory = $true)][string]$DestFolder,
        [string]$RecordID = ""
    )

    if (-not (Test-Path -LiteralPath $Video -PathType Leaf)) {
        throw "MEDIA_SOURCE_MISSING: $Video"
    }

    Ensure-WorkerDirectories -Paths @($DestFolder)
    if ([string]::IsNullOrWhiteSpace($RecordID)) {
        $RecordID = Get-OrCreateMediaRecordId -FilePath $Video
    }

    $Name = [System.IO.Path]::GetFileName($Video)
    $DestVideo = Join-Path $DestFolder $Name
    if (Test-Path -LiteralPath $DestVideo) {
        $Base = [System.IO.Path]::GetFileNameWithoutExtension($Name)
        $Ext = [System.IO.Path]::GetExtension($Name)
        $DestVideo = Join-Path $DestFolder ("{0}_{1}{2}" -f $Base, $RecordID.Substring(0, [Math]::Min(8, $RecordID.Length)), $Ext)
    }

    $TempSidecar = "$DestVideo.recordid.$([guid]::NewGuid().ToString('N')).tmp"
    $DestRecord = "$DestVideo.recordid"
    try {
        [System.IO.File]::WriteAllText($TempSidecar, $RecordID, (New-Object System.Text.UTF8Encoding($false)))
        Move-Item -LiteralPath $Video -Destination $DestVideo -ErrorAction Stop
        Move-Item -LiteralPath $TempSidecar -Destination $DestRecord -Force -ErrorAction Stop
        $SourceRecord = "$Video.recordid"
        if (Test-Path -LiteralPath $SourceRecord -PathType Leaf) {
            Remove-Item -LiteralPath $SourceRecord -Force -ErrorAction Stop
        }
    }
    catch {
        if ((Test-Path -LiteralPath $DestVideo -PathType Leaf) -and
            -not (Test-Path -LiteralPath $Video -PathType Leaf)) {
            try { Move-Item -LiteralPath $DestVideo -Destination $Video -ErrorAction Stop } catch { }
        }
        throw
    }
    finally {
        if (Test-Path -LiteralPath $TempSidecar -PathType Leaf) {
            Remove-Item -LiteralPath $TempSidecar -Force -ErrorAction SilentlyContinue
        }
    }

    if (-not (Test-Path -LiteralPath $DestVideo -PathType Leaf) -or
        -not (Test-Path -LiteralPath $DestRecord -PathType Leaf)) {
        throw "MEDIA_MOVE_VERIFICATION_FAILED: $DestVideo"
    }

    return $DestVideo
}

# SIMPLE VIDEO METADATA
# ============================================================

function Get-VideoMetadataSimple {

    param (
        [Parameter(Mandatory = $true)]
        [string]$FilePath
    )

    $Meta = [ordered]@{

        SHA256     = ""
        SizeMB     = 0
        Codec      = ""
        Bitrate    = 0
        Duration   = 0
        SampleRate = 0
        Channels   = 0
        Width      = 0
        Height     = 0
        FPS        = 0
        Status     = ""
        Integrity  = $false
    }

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        $Meta.Status = "FILE_NOT_FOUND"

        return $Meta
    }

    try {

        $Meta.SHA256 = (
            Get-FileHash `
                -LiteralPath $FilePath `
                -Algorithm SHA256 `
                -ErrorAction Stop
        ).Hash

        $Meta.SizeMB = [math]::Round(
            (
                Get-Item `
                    -LiteralPath $FilePath `
                    -ErrorAction Stop
            ).Length / 1MB,
            3
        )

        $Probe = & $FFprobePath `
            -v error `
            -show_entries format=duration,bit_rate `
            -show_streams `
            -of json `
            -- "$FilePath" 2>$null

        if ($Probe) {

            $Json = $Probe | ConvertFrom-Json

            if ($Json.format.duration) {

                $Meta.Duration = [math]::Round(
                    [double]$Json.format.duration,
                    2
                )
            }

            if ($Json.format.bit_rate) {

                $Meta.Bitrate = [int64]$Json.format.bit_rate
            }

            foreach ($Stream in $Json.streams) {

                if ($Stream.codec_type -eq "video") {

                    $Meta.Codec = $Stream.codec_name

                    if ($Stream.width) {
                        $Meta.Width = [int]$Stream.width
                    }

                    if ($Stream.height) {
                        $Meta.Height = [int]$Stream.height
                    }

                    if (
                        $Stream.avg_frame_rate -and
                        $Stream.avg_frame_rate -match "/"
                    ) {

                        $Parts = $Stream.avg_frame_rate.Split("/")

                        if (
                            [double]$Parts[1] -ne 0
                        ) {

                            $Meta.FPS = [math]::Round(
                                (
                                    [double]$Parts[0] /
                                    [double]$Parts[1]
                                ),
                                2
                            )
                        }
                    }

                    break
                }
            }

            foreach ($Stream in $Json.streams) {

                if ($Stream.codec_type -eq "audio") {

                    if ($Stream.sample_rate) {
                        $Meta.SampleRate = [int]$Stream.sample_rate
                    }

                    if ($Stream.channels) {
                        $Meta.Channels = [int]$Stream.channels
                    }

                    break
                }
            }
        }

        if (
            $Meta.Duration -le 0 -and
            $Meta.Bitrate -le 0
        ) {

            $Meta.Status = "NO_VIDEO_DATA"
        }
        elseif ($Meta.Duration -lt 2) {

            $Meta.Status = "TOO_SHORT"
        }
        elseif ($Meta.Bitrate -lt 8000) {

            $Meta.Status = "LOW_BITRATE"
        }
        else {

            $Meta.Status = "OK"
        }

        $Meta.Integrity = (
            $Meta.SizeMB -gt 0.05 -and
            $Meta.Duration -gt 1 -and
            $Meta.Bitrate -gt 8000
        )

    }
    catch {

        Write-WorkerLog `
            -Worker $Worker `
            -Level "WARN" `
            -Message `
            "Metadata extraction failed: $FilePath"

        Write-WorkerIntervention `
            -Worker $Worker `
            -Message `
            "$FilePath :: $($_.Exception.Message)"
    }

    return $Meta
}

# ============================================================
# FULL VIDEO METADATA
# ============================================================

function Get-VideoMetadata {

    param (
        [Parameter(Mandatory = $true)]
        [string]$FilePath
    )

    $Meta = [ordered]@{

        SHA256     = ""
        SizeMB     = 0
        Codec      = ""
        Bitrate    = 0
        Duration   = 0
        SampleRate = 0
        Channels   = 0
        Width      = 0
        Height     = 0
        FPS        = 0
    }

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        return $Meta
    }

    try {

        $Sha = [System.Security.Cryptography.SHA256]::Create()
        $Stream = [System.IO.File]::OpenRead($FilePath)

        try {

            $Hash = $Sha.ComputeHash($Stream)

        }
        finally {

            $Stream.Close()
            $Sha.Dispose()
        }

        $Meta.SHA256 = (
            [BitConverter]::ToString($Hash) -replace "-", ""
        ).ToLowerInvariant()

        $Meta.SizeMB = [math]::Round(
            (
                Get-Item `
                    -LiteralPath $FilePath `
                    -ErrorAction Stop
            ).Length / 1MB,
            4
        )

        $Probe = & $FFprobePath `
            -v error `
            -show_entries format=duration,bit_rate `
            -show_streams `
            -of json `
            -- "$FilePath" 2>$null

        if ($Probe) {

            $Json = $Probe | ConvertFrom-Json

            if ($Json.format.duration) {

                $Meta.Duration = [double]$Json.format.duration
            }

            if ($Json.format.bit_rate) {

                $Meta.Bitrate = [int64]$Json.format.bit_rate
            }

            foreach ($Stream in $Json.streams) {

                if ($Stream.codec_type -eq "video") {

                    $Meta.Codec = $Stream.codec_name

                    if ($Stream.width) {
                        $Meta.Width = [int]$Stream.width
                    }

                    if ($Stream.height) {
                        $Meta.Height = [int]$Stream.height
                    }

                    if (
                        $Stream.avg_frame_rate -and
                        $Stream.avg_frame_rate -match "/"
                    ) {

                        $Parts = $Stream.avg_frame_rate.Split("/")

                        if (
                            [double]$Parts[1] -ne 0
                        ) {

                            $Meta.FPS = [math]::Round(
                                (
                                    [double]$Parts[0] /
                                    [double]$Parts[1]
                                ),
                                2
                            )
                        }
                    }

                    break
                }
            }

            foreach ($Stream in $Json.streams) {

                if ($Stream.codec_type -eq "audio") {

                    if ($Stream.sample_rate) {
                        $Meta.SampleRate = [int]$Stream.sample_rate
                    }

                    if ($Stream.channels) {
                        $Meta.Channels = [int]$Stream.channels
                    }

                    break
                }
            }
        }

    }
    catch {

        Write-WorkerLog `
            -Worker $Worker `
            -Level "WARN" `
            -Message `
            "Metadata extraction failed: $FilePath"
    }

    return $Meta
}

# ============================================================
# VIDEO INTEGRITY
# ============================================================

function Test-VideoIntegrity {

    param (
        [Parameter(Mandatory = $true)]
        [string]$FilePath
    )

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        return $false
    }

    try {

        $Probe = & $FFprobePath `
            -v error `
            -show_entries format=duration,bit_rate `
            -show_streams `
            -of json `
            -- "$FilePath" 2>$null

        if (-not $Probe) {
            return $false
        }

        $Json = $Probe | ConvertFrom-Json

        $Duration = 0
        $Bitrate = 0

        if ($Json.format.duration) {
            $Duration = [double]$Json.format.duration
        }

        if ($Json.format.bit_rate) {
            $Bitrate = [int64]$Json.format.bit_rate
        }

        $Size = (
            Get-Item `
                -LiteralPath $FilePath `
                -ErrorAction Stop
        ).Length

        if ($Size -le 0) {
            return $false
        }

        if ($Duration -le 0) {
            return $false
        }

        if ($Bitrate -le 0) {
            return $false
        }

        return $true

    }
    catch {

        return $false
    }
}

# ============================================================
# SAFETY LIMITS
# ============================================================

$DecodeMaxSeconds = 5400
$MinOutputSize = 400000
$MaxOutputSize = 1073741824
$OutputExtension = ".mp4"

# ============================================================
# OUTPUT PATH
# ============================================================

function Get-OutputPath {

    param (
        [string]$FilePath,
        [string]$Method
    )

    $Name = [System.IO.Path]::GetFileNameWithoutExtension($FilePath)
    $RecordID = Get-OrCreateMediaRecordId -FilePath $FilePath
    $RecordSuffix = $RecordID.Substring(0, [Math]::Min(8, $RecordID.Length))

    $MethodDir = $MethodDirs[$Method]

    if (-not $MethodDir) {

        $MethodDir = Join-Path `
            $OutputRoot `
            $Method

        Ensure-WorkerDirectories `
            -Paths @($MethodDir)
    }

    Ensure-WorkerDirectories -Paths @($MethodDir)

    return Join-Path `
        $MethodDir `
        ($Name + "_" + $RecordSuffix + "_repaired" + $OutputExtension)
}

# ============================================================
# OUTPUT VALIDATION
# ============================================================

function Test-RepairOutput {

    param (
        [string]$FilePath
    )

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        return $false
    }

    $Size = (
        Get-Item `
            -LiteralPath $FilePath `
            -ErrorAction Stop
    ).Length

    if ($Size -lt $MinOutputSize) {
        return $false
    }

    if ($Size -gt $MaxOutputSize) {
        return $false
    }

    return $true
}

# ============================================================
# REPAIR — COPY / REMUX
# ============================================================

function Repair-WithCopy {

    param (
        [string]$FilePath
    )

    $Out = Get-OutputPath `
        $FilePath `
        "copy_remux"

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Attempt copy_remux: $FilePath"

    & $FFmpegPath `
        -hide_banner `
        -loglevel fatal `
        -nostats `
        -y `
        -t 300 `
        -err_detect ignore_err `
        -fflags +genpts `
        -i "$FilePath" `
        -c:v copy `
        -c:a copy `
        "$Out" 2>$null

    if (
        (Test-RepairOutput $Out) -and
        (Test-VideoIntegrity $Out)
    ) {

        return @{
            Success = $true
            Method  = "copy_remux"
            Path    = $Out
        }
    }

    if (
        Test-Path `
            -LiteralPath $Out
    ) {

        Remove-Item `
            -LiteralPath $Out `
            -Force `
            -ErrorAction SilentlyContinue
    }

    return @{ Success = $false }
}

# ============================================================
# REPAIR — FULL REENCODE
# ============================================================

function Repair-WithReencode {

    param (
        [string]$FilePath
    )

    $Out = Get-OutputPath `
        $FilePath `
        "full_reencode"

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Attempt full_reencode: $FilePath"

    & $FFmpegPath `
        -hide_banner `
        -loglevel fatal `
        -nostats `
        -y `
        -t 300 `
        -err_detect ignore_err `
        -fflags +genpts `
        -i "$FilePath" `
        -c:v libx264 `
        -preset fast `
        -crf 23 `
        -c:a aac `
        -b:a 128k `
        "$Out" 2>$null

    if (
        (Test-RepairOutput $Out) -and
        (Test-VideoIntegrity $Out)
    ) {

        return @{
            Success = $true
            Method  = "full_reencode"
            Path    = $Out
        }
    }

    if (
        Test-Path `
            -LiteralPath $Out
    ) {

        Remove-Item `
            -LiteralPath $Out `
            -Force `
            -ErrorAction SilentlyContinue
    }

    return @{ Success = $false }
}

# ============================================================
# REPAIR — RAW SALVAGE
# ============================================================

function Repair-WithSalvage {

    param (
        [string]$FilePath
    )

    $Out = Get-OutputPath `
        $FilePath `
        "raw_salvage"

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Attempt raw_salvage: $FilePath"

    & $FFmpegPath `
        -hide_banner `
        -loglevel fatal `
        -nostats `
        -y `
        -t 300 `
        -fflags +discardcorrupt `
        -err_detect ignore_err `
        -i "$FilePath" `
        -c:v libx264 `
        -preset veryfast `
        -crf 28 `
        -c:a aac `
        -b:a 96k `
        "$Out" 2>$null

    if (
        (Test-RepairOutput $Out) -and
        (Test-VideoIntegrity $Out)
    ) {

        return @{
            Success = $true
            Method  = "raw_salvage"
            Path    = $Out
        }
    }

    if (
        Test-Path `
            -LiteralPath $Out
    ) {

        Remove-Item `
            -LiteralPath $Out `
            -Force `
            -ErrorAction SilentlyContinue
    }

    return @{ Success = $false }
}

# ============================================================
# REPAIR — DEEP PROBE SALVAGE
# ============================================================

function Repair-WithDeepSalvage {

    param (
        [string]$FilePath
    )

    $Out = Get-OutputPath `
        $FilePath `
        "deep_probe_salvage"

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Attempt deep_probe_salvage: $FilePath"

    & $FFmpegPath `
        -hide_banner `
        -loglevel fatal `
        -nostats `
        -y `
        -t 300 `
        -max_muxing_queue_size 4096 `
        -analyzeduration 100M `
        -probesize 100M `
        -fflags +discardcorrupt `
        -err_detect ignore_err `
        -i "$FilePath" `
        -c:v libx264 `
        -preset veryfast `
        -crf 26 `
        -c:a aac `
        -b:a 128k `
        "$Out" 2>$null

    if (
        (Test-RepairOutput $Out) -and
        (Test-VideoIntegrity $Out)
    ) {

        return @{
            Success = $true
            Method  = "deep_probe_salvage"
            Path    = $Out
        }
    }

    if (
        Test-Path `
            -LiteralPath $Out
    ) {

        Remove-Item `
            -LiteralPath $Out `
            -Force `
            -ErrorAction SilentlyContinue
    }

    return @{ Success = $false }
}

# ============================================================
# REPAIR — ULTRA DEEP SALVAGE
# ============================================================

function Repair-UltraSalvage {

    param (
        [string]$FilePath
    )

    $Out = Get-OutputPath `
        $FilePath `
        "ultra_deep_salvage"

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Attempt ultra_deep_salvage: $FilePath"

    & $FFmpegPath `
        -hide_banner `
        -loglevel fatal `
        -nostats `
        -y `
        -t 300 `
        -analyzeduration 50M `
        -probesize 50M `
        -fflags +discardcorrupt+genpts `
        -err_detect ignore_err `
        -i "$FilePath" `
        -c:v libx264 `
        -preset ultrafast `
        -crf 30 `
        -c:a aac `
        -b:a 96k `
        "$Out" 2>$null

    if (
        (Test-RepairOutput $Out) -and
        (Test-VideoIntegrity $Out)
    ) {

        return @{
            Success = $true
            Method  = "ultra_deep_salvage"
            Path    = $Out
        }
    }

    if (
        Test-Path `
            -LiteralPath $Out
    ) {

        Remove-Item `
            -LiteralPath $Out `
            -Force `
            -ErrorAction SilentlyContinue
    }

    return @{ Success = $false }
}

# ============================================================
# REPAIR — SEGMENT SCAN
# ============================================================

function Repair-SegmentScan {

    param (
        [string]$FilePath
    )

    if ([string]::IsNullOrWhiteSpace($FilePath)) {

        Write-WorkerLog `
            -Worker $Worker `
            -Level "WARN" `
            -Message "SegmentScan skipped: InputPath is null"

        return @{ Success = $false }
    }

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        Write-WorkerLog `
            -Worker $Worker `
            -Level "WARN" `
            -Message "SegmentScan skipped: file not found -> $FilePath"

        return @{ Success = $false }
    }

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Attempt segment_scan recovery..."

    $SegmentDuration = 15
    $MaxTotalScan = 900
    $Step = 15
    $MinFileSize = 200000
    $MinDuration = 3

    $BaseName = [System.IO.Path]::GetFileNameWithoutExtension(
        $FilePath
    )

    $FileOutDir = Join-Path `
        $MethodDirs["segment_scan"] `
        $BaseName

    if (
        Test-Path `
            -LiteralPath $FileOutDir
    ) {

        Remove-Item `
            -LiteralPath $FileOutDir `
            -Recurse `
            -Force `
            -ErrorAction SilentlyContinue
    }

    Ensure-WorkerDirectories `
        -Paths @($FileOutDir)

    $ValidSegments = @()

    for (
        $T = 0;
        $T -lt $MaxTotalScan;
        $T += $Step
    ) {

        $OutFile = Join-Path `
            $FileOutDir `
            ("seg_{0}.mp4" -f $T)

        & $FFmpegPath `
            -hide_banner `
            -loglevel error `
            -threads 2 `
            -ss $T `
            -t $SegmentDuration `
            -err_detect ignore_err `
            -fflags +discardcorrupt+genpts `
            -i "$FilePath" `
            -c:v libx264 `
            -preset ultrafast `
            -crf 30 `
            -c:a aac `
            -b:a 96k `
            "$OutFile" 2>$null

        if (-not (
            Test-Path `
                -LiteralPath $OutFile `
                -PathType Leaf
        )) {

            continue
        }

        $Size = (
            Get-Item `
                -LiteralPath $OutFile `
                -ErrorAction SilentlyContinue
        ).Length

        if ($Size -lt $MinFileSize) {

            Remove-Item `
                -LiteralPath $OutFile `
                -Force `
                -ErrorAction SilentlyContinue

            continue
        }

        $Probe = & $FFprobePath `
            -v error `
            -show_entries format=duration `
            -of default=noprint_wrappers=1:nokey=1 `
            "$OutFile" 2>$null

        $DurationValue = 0

        if ($Probe) {

            [double]::TryParse(
                (($Probe | Select-Object -First 1).ToString()),
                [ref]$DurationValue
            ) | Out-Null
        }

        if (
            -not $Probe -or
            $DurationValue -lt $MinDuration
        ) {

            Remove-Item `
                -LiteralPath $OutFile `
                -Force `
                -ErrorAction SilentlyContinue

            continue
        }

        $CleanName = Join-Path `
            $FileOutDir `
            ("clean_{0}.mp4" -f $T)

        Rename-Item `
            -LiteralPath $OutFile `
            -NewName (
                [System.IO.Path]::GetFileName($CleanName)
            ) `
            -Force

        $ValidSegments += $CleanName
    }

    if ($ValidSegments.Count -gt 0) {

        Write-WorkerLog `
            -Worker $Worker `
            -Level "SUCCESS" `
            -Message `
            "Segment SUCCESS: $($ValidSegments.Count) clean segments"

        return @{
            Success = $true
            Method  = "segment_scan"
            Path    = $FileOutDir
            Count   = $ValidSegments.Count
        }
    }

    Write-WorkerLog `
        -Worker $Worker `
        -Level "WARN" `
        -Message "Segment FAILED: no valid segments"

    return @{
        Success = $false
    }
}

# ============================================================
# REPAIR SCORE
# ============================================================

function Get-RepairScore {

    param (
        [string]$FilePath
    )

    if (-not (
        Test-Path `
            -LiteralPath $FilePath `
            -PathType Leaf
    )) {

        return 0
    }

    $Meta = Get-VideoMetadata `
        $FilePath

    $Score = 0

    if ($Meta) {

        if ($Meta.Duration -gt 10) {
            $Score += 2
        }

        if ($Meta.Bitrate -gt 500) {
            $Score += 1
        }
    }

    if (
        Test-VideoIntegrity `
            $FilePath
    ) {

        $Score += 3
    }

    return $Score
}

# ============================================================
# REPAIR REGISTRY
# ============================================================

function Write-RepairRegistry {
    param([pscustomobject]$Entry)

    if ($null -eq $Entry) {
        throw "REPAIR_REGISTRY_ENTRY_REQUIRED"
    }

    $ExpectedColumns = @($Entry.PSObject.Properties | ForEach-Object { $_.Name })
    $RegistryParent = Split-Path -Parent $RegistryPath
    Ensure-WorkerDirectories -Paths @($RegistryParent)

    if (Test-Path -LiteralPath $RegistryPath -PathType Leaf) {
        try {
            $ExistingRows = @(Import-Csv -LiteralPath $RegistryPath -ErrorAction Stop)
            $ExistingColumns = @()
            if ($ExistingRows.Count -gt 0) {
                $ExistingColumns = @($ExistingRows[0].PSObject.Properties | ForEach-Object { $_.Name })
            }
            else {
                $HeaderLine = Get-Content -LiteralPath $RegistryPath -First 1 -ErrorAction Stop
                if (-not [string]::IsNullOrWhiteSpace($HeaderLine)) {
                    $ExistingColumns = @($HeaderLine -split ',')
                    $ExistingColumns = @($ExistingColumns | ForEach-Object { $_.Trim().Trim('"') })
                }
            }

            $SchemaMatches = ($ExistingColumns.Count -eq $ExpectedColumns.Count)
            if ($SchemaMatches) {
                for ($i = 0; $i -lt $ExpectedColumns.Count; $i++) {
                    if ($ExistingColumns[$i] -ne $ExpectedColumns[$i]) {
                        $SchemaMatches = $false
                        break
                    }
                }
            }

            if (-not $SchemaMatches) {
                $TempPath = "$RegistryPath.$([guid]::NewGuid().ToString('N')).migrating"
                try {
                    $NormalizedRows = @(
                        foreach ($OldRow in $ExistingRows) {
                            $Values = [ordered]@{}
                            foreach ($Column in $ExpectedColumns) {
                                if ($OldRow.PSObject.Properties[$Column]) {
                                    $Values[$Column] = $OldRow.$Column
                                }
                                else {
                                    $Values[$Column] = ""
                                }
                            }
                            [pscustomobject]$Values
                        }
                    )

                    if ($NormalizedRows.Count -gt 0) {
                        $NormalizedRows | Export-Csv -LiteralPath $TempPath -NoTypeInformation -Encoding UTF8 -ErrorAction Stop
                    }
                    else {
                        $HeaderObject = [ordered]@{}
                        foreach ($Column in $ExpectedColumns) { $HeaderObject[$Column] = "" }
                        [pscustomobject]$HeaderObject | Export-Csv -LiteralPath $TempPath -NoTypeInformation -Encoding UTF8 -ErrorAction Stop
                    }

                    Move-Item -LiteralPath $TempPath -Destination $RegistryPath -Force -ErrorAction Stop
                }
                finally {
                    if (Test-Path -LiteralPath $TempPath -PathType Leaf) {
                        Remove-Item -LiteralPath $TempPath -Force -ErrorAction SilentlyContinue
                    }
                }
            }
        }
        catch {
            $LegacyPath = "$RegistryPath.legacy.$([datetime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')).csv"
            Move-Item -LiteralPath $RegistryPath -Destination $LegacyPath -Force -ErrorAction Stop
            Write-WorkerIntervention -Worker $Worker -Message "REPAIR_REGISTRY_LEGACY_ARCHIVED path=$LegacyPath reason=$($_.Exception.Message)"
        }
    }

    if (-not (Test-Path -LiteralPath $RegistryPath -PathType Leaf)) {
        $Entry | Export-Csv -LiteralPath $RegistryPath -NoTypeInformation -Encoding UTF8 -ErrorAction Stop
    }
    else {
        $Entry | Export-Csv -LiteralPath $RegistryPath -NoTypeInformation -Encoding UTF8 -Append -ErrorAction Stop
    }
}

# MAIN PIPELINE
# ============================================================

$Success = 0
$Failed = 0
$Processed = 0
$StageRecords = New-Object System.Collections.ArrayList

try {

    $Files = @(
        Get-ChildItem `
            -LiteralPath $InputPath `
            -File `
            -Recurse `
            -ErrorAction Stop |
        Where-Object {

            $Extension = $_.Extension.ToLowerInvariant()

            $Extension -in $VideoExtensions
        }
    )

    Write-WorkerLog `
        -Worker $Worker `
        -Message "Video files detected: $($Files.Count)"

    # ========================================================
    # EMPTY
    # ========================================================

    if ($Files.Count -eq 0) {

        Complete-Worker `
            -Worker $Worker `
            -Result "EMPTY" `
            -Data @{
                processed = 0
                success   = 0
                failed    = 0
                skipped   = 0
                records   = @()
                paths = @{
                    input    = $InputPath
                    output   = $OutputRoot
                    review_failed = $ReviewFailedRoot
                    skip     = $SkippedRoot
                    registry = $RegistryPath
                    signal   = $SignalPath
                }
            }

        Write-WorkerLog `
            -Worker $Worker `
            -Message "No repairable video files found."

        exit 0
    }

    # ========================================================
    # PROCESS FILES
    # ========================================================

    foreach ($File in $Files) {

        $OutPath = ""
        $Results = @()
        $SegmentResult = $null
        $OutMeta = $null
        $MetaBefore = $null
        $Status = "FAILED"
        $Method = $null
        $Confidence = $null
        $RecordID = $null
        $FileError = $null
        $FinalHealth = $null
        $Integrity = $false
        $RegistryWritten = $false

        try {

            $Processed++

            Write-WorkerLog `
                -Worker $Worker `
                -Message "Processing file: $($File.FullName)"
            
            # ------------------------------------------------
            # RECORD ID
            # ------------------------------------------------
            $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName
            $IDFile = "$($File.FullName).recordid"

            # ORIGINAL METADATA
            # ------------------------------------------------

            $MetaBefore = Get-VideoMetadata `
                $File.FullName

            # ------------------------------------------------
            # REPAIR METHODS
            # ------------------------------------------------

            $Methods = @(
                "Repair-WithCopy"
                "Repair-WithReencode"
                "Repair-WithSalvage"
                "Repair-WithDeepSalvage"
                "Repair-UltraSalvage"
            )

            foreach ($MethodName in $Methods) {

                Write-WorkerLog `
                    -Worker $Worker `
                    -Message "Running method: $MethodName"

                $RepairResult = & $MethodName `
                    $File.FullName

                if (
                    $RepairResult -and
                    $RepairResult.Success
                ) {

                    Write-WorkerLog `
                        -Worker $Worker `
                        -Level "SUCCESS" `
                        -Message `
                        "Method succeeded: $($RepairResult.Method)"

                    $Results += $RepairResult

                    $Recovered += $RepairResult.Path
                }
            }

            # ------------------------------------------------
            # SEGMENT FALLBACK
            # ------------------------------------------------

            Write-WorkerLog `
                -Worker $Worker `
                -Message "Running method: Repair-SegmentScan"

            $SegmentResult = Repair-SegmentScan `
                $File.FullName

            if (
                $SegmentResult -and
                $SegmentResult.Success
            ) {

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level "SUCCESS" `
                    -Message "Segment recovery SUCCESS"
            }

            # ------------------------------------------------
            # FINAL DECISION
            # ------------------------------------------------

            $Status = "FAILED"
            $Method = "failed"
            $OutMeta = $null
            $Integrity = $false
            $Confidence = "LOW"

            # ------------------------------------------------
            # BEST NORMAL REPAIR
            # ------------------------------------------------

            if ($Results.Count -gt 0) {

                $BestFile = $Results |
                    Where-Object {

                        $_.Success -eq $true -and
                        $_.Method -ne "segment_scan" -and
                        $_.Path -and
                        (
                            Test-Path `
                                -LiteralPath $_.Path `
                                -PathType Leaf
                        )
                    } |
                    Sort-Object {
                        Get-RepairScore $_.Path
                    } `
                    -Descending |
                    Select-Object -First 1

                if (
                    $BestFile -and
                    $BestFile.Path -and
                    (
                        Test-Path `
                            -LiteralPath $BestFile.Path `
                            -PathType Leaf
                    )
                ) {

                    $Score = Get-RepairScore `
                        $BestFile.Path

                    $Integrity = Test-VideoIntegrity `
                        $BestFile.Path

                    $Status = "SUCCESS"
                    $Method = $BestFile.Method

                    $OutMeta = Get-VideoMetadata `
                        $BestFile.Path

                    $OutPath = $BestFile.Path

                    $Success++

                    if ($Score -ge 5) {
                        $Confidence = "HIGH"
                    }
                    elseif ($Score -ge 3) {
                        $Confidence = "MEDIUM"
                    }
                    else {
                        $Confidence = "LOW"
                    }

                    Write-WorkerLog `
                        -Worker $Worker `
                        -Level "SUCCESS" `
                        -Message `
                        "FINAL selected via $Method | Score=$Score | Confidence=$Confidence"
                }
            }

            # ------------------------------------------------
            # SEGMENT FALLBACK
            # ------------------------------------------------

            if (
                $Status -eq "FAILED" -and
                $SegmentResult -and
                $SegmentResult.Success
            ) {

                $Status = "SUCCESS"
                $Method = "segment_scan"
                $OutPath = $SegmentResult.Path
                $Integrity = $true
                $Confidence = "MEDIUM"

                $Success++

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level "SUCCESS" `
                    -Message `
                    "FINAL selected via segment_scan ($($SegmentResult.Count) segments) | Confidence=$Confidence"
            }

            # ------------------------------------------------
            # SUCCESS HANDLING
            # ------------------------------------------------

            if ($Status -eq "SUCCESS") {

                if ($Method -ne "segment_scan") {

                    $FinalPath = Move-WithID `
                        -Video $OutPath `
                        -DestFolder $OutputRoot `
                        -RecordID $RecordID

                    $OutPath = $FinalPath
                }
                else {

                    $SegmentName = "recovered_{0}_{1}" -f $File.BaseName, $RecordID.Substring(0, [Math]::Min(8, $RecordID.Length))
                    $SegmentDestination = Join-Path $OutputRoot $SegmentName

                    if (Test-Path -LiteralPath $SegmentDestination) {
                        $SegmentName = "{0}_{1}" -f $SegmentName, ([guid]::NewGuid().ToString("N").Substring(0,6))
                        $SegmentDestination = Join-Path $OutputRoot $SegmentName
                    }

                    Move-Item `
                        -LiteralPath $OutPath `
                        -Destination $SegmentDestination `
                        -ErrorAction Stop

                    $OutPath = $SegmentDestination
                    [System.IO.File]::WriteAllText(
                        "$SegmentDestination.recordid",
                        $RecordID,
                        (New-Object System.Text.UTF8Encoding($false))
                    )
                }

                if (
                    Test-Path `
                        -LiteralPath $File.FullName `
                        -PathType Leaf
                ) {

                    Remove-Item `
                        -LiteralPath $File.FullName `
                        -Force `
                        -ErrorAction Stop

                }

                if (Test-Path -LiteralPath $IDFile -PathType Leaf) {
                    Remove-Item -LiteralPath $IDFile -Force -ErrorAction Stop
                }

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level "SUCCESS" `
                    -Message `
                    "VIDEO_REPAIR SUCCESS | RecordID=$RecordID | Method=$Method | Confidence=$Confidence"

                Write-WorkerIntervention `
                    -Worker $Worker `
                    -Message `
                    "Repair completed successfully | RecordID=$RecordID | Output=$OutPath"
            }

            # ------------------------------------------------
            # FAILURE
            # ------------------------------------------------

            if ($Status -eq "FAILED") {

                if ([string]::IsNullOrWhiteSpace($FileError)) { $FileError = "ALL_REPAIR_METHODS_FAILED" }
                $Failed++

                if (
                    Test-Path `
                        -LiteralPath $File.FullName `
                        -PathType Leaf
                ) {

                    $OutPath = Move-WithID `
                        -Video $File.FullName `
                        -DestFolder $ReviewFailedRoot `
                        -RecordID $RecordID
                }

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level "WARN" `
                    -Message `
                    "REPAIR FAILED: $($File.FullName)"

                Write-WorkerIntervention `
                    -Worker $Worker `
                    -Message `
                    "$($File.FullName) :: all repair methods failed"

                # This is a BUSINESS FAILURE.
                # The worker itself continues its lifecycle.
            }

            # ------------------------------------------------
            # CLEAN TEMP OUTPUTS
            # ------------------------------------------------

            foreach ($Result in $Results) {

                if (
                    $Result.Path -and
                    (
                        Test-Path `
                            -LiteralPath $Result.Path
                    ) -and
                    $Result.Path -ne $OutPath
                ) {

                    Remove-Item `
                        -LiteralPath $Result.Path `
                        -Force `
                        -ErrorAction SilentlyContinue
                }
            }

            # ------------------------------------------------
            # OUTPUT METADATA
            # ------------------------------------------------

            if (
                $OutPath -and
                (
                    Test-Path `
                        -LiteralPath $OutPath `
                        -PathType Leaf
                )
            ) {

                $OutMeta = Get-VideoMetadataSimple `
                    -FilePath $OutPath
            }

            # ------------------------------------------------
            # HEALTH THRESHOLDS
            # ------------------------------------------------

            $MinSizeMB = 0.2
            $MinDurationSec = 3
            $MinBitrate = 50000

            $GoodDuration = 30
            $GoodBitrate = 500000

            $ValidSize = (
                $OutMeta -and
                $OutMeta.SizeMB -ge $MinSizeMB
            )

            $ValidDuration = (
                $OutMeta -and
                $OutMeta.Duration -ge $MinDurationSec
            )

            $ValidBitrate = (
                $OutMeta -and
                $OutMeta.Bitrate -ge $MinBitrate
            )

            $HealthScore = 0

            if ($ValidSize) {
                $HealthScore++
            }

            if ($ValidDuration) {
                $HealthScore++
            }

            if ($ValidBitrate) {
                $HealthScore++
            }

            # ------------------------------------------------
            # FINAL HEALTH
            # ------------------------------------------------

            if (-not $OutMeta) {

                $FinalHealth = "BAD"
            }
            elseif (
                $Integrity -and
                $HealthScore -eq 3 -and
                $OutMeta.Duration -ge $GoodDuration -and
                $OutMeta.Bitrate -ge $GoodBitrate
            ) {

                $FinalHealth = "GOOD"
            }
            elseif (
                $HealthScore -ge 2 -or
                $Confidence -eq "MEDIUM"
            ) {

                $FinalHealth = "MEDIUM"
            }
            elseif (
                $HealthScore -eq 1 -or
                $Confidence -eq "LOW"
            ) {

                $FinalHealth = "WEAK"
            }
            else {

                $FinalHealth = "BAD"
            }

            # ------------------------------------------------
            # REPAIR REGISTRY
            # ------------------------------------------------

            $Entry = [PSCustomObject]@{

                RecordID = $RecordID

                RepairID = [guid]::NewGuid().ToString()

                RepairDate = (
                    Get-Date
                ).ToString("yyyy-MM-dd HH:mm:ss")

                FileName = $File.Name

                FullPath = $OutPath

                RepairMethod = $Method

                Status = $Status

                Codec = if ($OutMeta) {
                    $OutMeta.Codec
                }
                else {
                    ""
                }

                OutputSHA256 = if ($OutMeta) {
                    $OutMeta.SHA256
                }
                else {
                    ""
                }

                OutputSizeMB = if ($OutMeta) {
                    $OutMeta.SizeMB
                }
                else {
                    0
                }

                OutputDuration = if ($OutMeta) {
                    $OutMeta.Duration
                }
                else {
                    0
                }

                OutputBitrate = if ($OutMeta) {
                    $OutMeta.Bitrate
                }
                else {
                    0
                }

                OutputSampleRate = if ($OutMeta) {
                    $OutMeta.SampleRate
                }
                else {
                    0
                }

                OutputChannels = if ($OutMeta) {
                    $OutMeta.Channels
                }
                else {
                    0
                }

                IntegrityCheck = if ($OutMeta) {
                    $OutMeta.Integrity
                }
                else {
                    $Integrity
                }

                OutputStatus = if ($OutMeta) {
                    $OutMeta.Status
                }
                else {
                    $Status
                }

                FinalHealthScore = $FinalHealth

                Notes = "$Method ($Confidence)"
            }

            Write-RepairRegistry `
                -Entry $Entry
            $RegistryWritten = $true
        }
        catch {

            # =================================================
            # PER-FILE EXECUTION ERROR
            # =================================================

            $Failed++
            $FileError = $_.Exception.Message
            $Status = "FAILED"

            Write-WorkerLog `
                -Worker $Worker `
                -Level "WARN" `
                -Message `
                "Unexpected repair exception: $($File.FullName)"

            Write-WorkerIntervention `
                -Worker $Worker `
                -Message `
                "$($File.FullName) :: $($_.Exception.Message)"

            try {
                if (Test-Path -LiteralPath $File.FullName -PathType Leaf) {
                    if ([string]::IsNullOrWhiteSpace([string]$RecordID)) {
                        $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName
                    }
                    $OutPath = Move-WithID -Video $File.FullName -DestFolder $ReviewFailedRoot -RecordID $RecordID
                }
            }
            catch {
                Write-WorkerError -Worker $Worker -Message "REPAIR_QUARANTINE_FAILED | File=$($File.FullName) | $($_.Exception.Message)"
            }
        }

        if (-not $RegistryWritten) {
            try {
                $FallbackEntry = [pscustomobject][ordered]@{
                    RecordID = $RecordID
                    RepairID = ([guid]::NewGuid()).ToString()
                    RepairDate = [datetime]::UtcNow.ToString("yyyy-MM-dd HH:mm:ss")
                    FileName = $File.Name
                    FullPath = $OutPath
                    RepairMethod = $Method
                    Status = "FAILED"
                    Codec = ""
                    OutputSHA256 = ""
                    OutputSizeMB = 0
                    OutputDuration = 0
                    OutputBitrate = 0
                    OutputSampleRate = 0
                    OutputChannels = 0
                    IntegrityCheck = "ERROR"
                    OutputStatus = "FAILED"
                    FinalHealthScore = "BAD"
                    Notes = if ($FileError) { [string]$FileError } else { "REPAIR_FILE_FAILURE" }
                }
                Write-RepairRegistry -Entry $FallbackEntry
                $RegistryWritten = $true
            }
            catch {
                Write-WorkerError -Worker $Worker -Message "REPAIR_REGISTRY_WRITE_FAILED | RecordID=$RecordID | $($_.Exception.Message)"
            }
        }

        $SignalMeta = if ($OutMeta) { $OutMeta } elseif ($MetaBefore) { $MetaBefore } else { $null }
        [void]$StageRecords.Add([ordered]@{
            file = $File.Name; source = $File.FullName; destination = $OutPath
            outcome = $Status; error = $FileError; record_id = $RecordID
            metadata = @{
                size_mb = if ($SignalMeta) { $SignalMeta.SizeMB } else { $null }
                duration_seconds = if ($SignalMeta) { $SignalMeta.Duration } else { $null }
                resolution = if ($SignalMeta -and $SignalMeta.Width -and $SignalMeta.Height) { @{ width = $SignalMeta.Width; height = $SignalMeta.Height } } else { $null }
                video_codec = if ($SignalMeta) { $SignalMeta.Codec } else { $null }
                bitrate_kbps = if ($SignalMeta) { [math]::Round(([double]$SignalMeta.Bitrate / 1000), 2) } else { $null }
                sha256 = if ($SignalMeta) { $SignalMeta.SHA256 } else { $null }
            }
            operation = @{ method = $Method; confidence = $Confidence; integrity = $Integrity; final_health = $FinalHealth }
        })
    }

}
catch {

    # ========================================================
    # TRUE WORKER EXECUTION FAILURE
    # ========================================================

    $Message = $_.Exception.Message

    Write-WorkerFatal `
        -Worker $Worker `
        -Message $Message

    Fail-WorkerExecution `
        -Worker $Worker `
        -ErrorMessage $Message `
        -Extra @{
            processed = $Processed
            success = $Success
            failed = $Failed
            records = @($StageRecords.ToArray())
        }

    exit 1
}

# ============================================================
# FINAL BUSINESS RESULT
# ============================================================

$BusinessResult = "SUCCESS"

if (
    $Failed -gt 0 -and
    $Success -eq 0
) {

    $BusinessResult = "FAILED"
}
elseif ($Failed -gt 0) {

    $BusinessResult = "PARTIAL"
}
elseif (
    $Success -eq 0 -and
    $Processed -eq 0
) {

    $BusinessResult = "EMPTY"
}

# ============================================================
# FINAL WORKER SIGNAL
# ============================================================

Complete-Worker `
    -Worker $Worker `
    -Result $BusinessResult `
    -Data @{
        processed = $Processed
        success   = $Success
        failed    = $Failed
        skipped   = 0
        records   = @($StageRecords.ToArray())
        paths = @{
            input    = $InputPath
            output   = $OutputRoot
            review_failed = $ReviewFailedRoot
            skip     = $SkippedRoot
            registry = $RegistryPath
            signal   = $SignalPath
        }
    }

# ============================================================
# FINAL LOG
# ============================================================

Write-WorkerLog `
    -Worker $Worker `
    -Message "Processed: $Processed"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Success: $Success"

Write-WorkerLog `
    -Worker $Worker `
    -Message "Failed: $Failed"

Write-WorkerLog `
    -Worker $Worker `
    -Level "SUCCESS" `
    -Message `
    "=== VIDEO REPAIR PIPELINE COMPLETED === Result=$BusinessResult"

# ============================================================
# PROCESS EXIT
# ============================================================

exit 0
'@

    $videospeed = @'
# =======================================================
# KAYA PERSONAL OS — VIDEO SPEED WORKER
# =======================================================
# Worker-specific business logic only.
#
# Common responsibilities are delegated to:
# SYSTEM\constitution\worker.runtime.ps1
#
# Lifecycle semantics:
#   execution_state = worker execution lifecycle
#   result          = business result
#   status          = execution lifecycle compatibility field
#
# A business failure does NOT mean worker execution failed.
# =======================================================

[CmdletBinding()]
param(
    [string]$InputPath      = "",
    [string]$PersonalOSRoot = ""
)

# =======================================================
# BASIC PROCESS CONFIGURATION
# =======================================================

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues['Out-File:Encoding'] = 'utf8'

# =======================================================
# RESOLVE SCRIPT / CONTEXT
# =======================================================

$ScriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

if ([string]::IsNullOrWhiteSpace($ScriptRoot)) {
    $ScriptRoot = (Get-Location).Path
}

if (-not [string]::IsNullOrWhiteSpace($PersonalOSRoot)) {
    $ResolvedPersonalOSRoot = [System.IO.Path]::GetFullPath(
        $PersonalOSRoot
    )
}
else {
    $ResolvedPersonalOSRoot = $ScriptRoot

    for ($i = 0; $i -lt 3; $i++) {
        $ResolvedPersonalOSRoot = Split-Path -Parent `
            $ResolvedPersonalOSRoot
    }

    $PersonalOSRoot = $ResolvedPersonalOSRoot
}

# =======================================================
# NEXUS CONTEXT
# =======================================================

if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {
    Write-Error "NEXUS_CONTEXT_PATH is not configured."
    exit 1
}

$ContextPath = $env:NEXUS_CONTEXT_PATH

if (-not (Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    Write-Error "NEXUS context not found: $ContextPath"
    exit 1
}

# =======================================================
# COMMON WORKER RUNTIME
# =======================================================

$CommonRuntime = Join-Path `
    $ResolvedPersonalOSRoot `
    "SYSTEM\constitution\worker.runtime.ps1"

if (-not (Test-Path -LiteralPath $CommonRuntime -PathType Leaf)) {
    Write-Error "Common worker runtime not found: $CommonRuntime"
    exit 1
}

. $CommonRuntime

# =======================================================
# INITIALIZE WORKER
# =======================================================

$Worker = $null

try {

    $Worker = Initialize-WorkerRuntime `
        -Name "video.speed" `
        -Service "media" `
        -Stage "speed" `
        -ContextPath $ContextPath `
        -PersonalOSRoot $PersonalOSRoot

}
catch {

    Write-Error "Unable to initialize video.speed worker."
    Write-Error $_.Exception.Message
    exit 1
}

# =======================================================
# WORKER PATHS
# =======================================================

$Paths = $Worker.Paths

$InputDirectory = $Paths.MediaSpeed
$OutputDirectory = $Paths.MediaOutput
$ReviewFailedDirectory = Join-Path $Paths.MediaReview "failed"

$DataRoot = $Paths.MediaData
$RegistryDirectory = $Paths.MediaRegistry

$SignalPath = $Paths.Signal

$RegistryPath = Join-Path `
    $RegistryDirectory `
    "video.speed.registry.csv"

# =======================================================
# INITIALIZE DIRECTORIES
# =======================================================

try {

    Ensure-WorkerDirectories -Worker $Worker

    New-Item `
        -ItemType Directory `
        -Force `
        -Path `
            $InputDirectory,
            $OutputDirectory,
            $ReviewFailedDirectory,
            $RegistryDirectory |
        Out-Null

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error $_.Exception.Message

    exit 1
}

# =======================================================
# LOG START
# =======================================================

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "=== VIDEO SPEED WORKER STARTED ==="

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "Input=$InputDirectory"

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "Output=$OutputDirectory"

# =======================================================
# FFMPEG / FFPROBE
# =======================================================

try {

    $FFmpegCommand = Get-Command `
        ffmpeg `
        -ErrorAction SilentlyContinue

    $FFprobeCommand = Get-Command `
        ffprobe `
        -ErrorAction SilentlyContinue

    if (-not $FFmpegCommand) {

        Write-WorkerError `
            -Worker $Worker `
            -Message "FFmpeg executable not found."

        Fail-WorkerExecution `
            -Worker $Worker `
            -Error "FFmpeg executable not found."

        exit 1
    }

    if (-not $FFprobeCommand) {

        Write-WorkerError `
            -Worker $Worker `
            -Message "FFprobe executable not found."

        Fail-WorkerExecution `
            -Worker $Worker `
            -Error "FFprobe executable not found."

        exit 1
    }

    $FFmpegPath = $FFmpegCommand.Source
    $FFprobePath = $FFprobeCommand.Source

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "FFmpeg=$FFmpegPath"

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "FFprobe=$FFprobePath"

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error $_.Exception.Message

    exit 1
}

# =======================================================
# INPUT RESOLUTION
# =======================================================

if ([string]::IsNullOrWhiteSpace($InputPath)) {
    $InputPath = $InputDirectory
}

if (-not (Test-Path -LiteralPath $InputPath)) {

    Write-WorkerError `
        -Worker $Worker `
        -Message "Input path not found: $InputPath"

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error "Input path not found: $InputPath"

    exit 1
}

# =======================================================
# REGISTRY INITIALIZATION
# =======================================================

try {

    if (-not (Test-Path -LiteralPath $RegistryPath)) {

        "RecordID;SpeedID;SpeedDate;FileName;FullPath;SHA256;SizeMB;Duration;Bitrate;Width;Height;RatioPercent;IntegrityCheck;Status" |
            Out-File `
                -LiteralPath $RegistryPath `
                -Encoding UTF8
    }

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error "Unable to initialize speed registry: $($_.Exception.Message)"

    exit 1
}

# =======================================================
# VIDEO METADATA
# =======================================================

function Get-VideoMetadata {

    param(
        [Parameter(Mandatory = $true)]
        [string]$FilePath
    )

    $Meta = [ordered]@{
        SHA256  = ""
        SizeMB  = 0
        Duration = 0
        Bitrate = 0
        Width   = 0
        Height  = 0
        Codec   = ""
    }

    if (-not (Test-Path -LiteralPath $FilePath)) {
        return $Meta
    }

    try {

        # ------------------------------------------------
        # SHA256
        # ------------------------------------------------

        $SHA = [System.Security.Cryptography.SHA256]::Create()
        $Stream = [System.IO.File]::OpenRead($FilePath)

        try {

            $Hash = $SHA.ComputeHash($Stream)

        }
        finally {

            $Stream.Close()
            $SHA.Dispose()
        }

        $Meta.SHA256 = (
            [BitConverter]::ToString($Hash) -replace "-", ""
        ).ToLower()

        # ------------------------------------------------
        # FILE SIZE
        # ------------------------------------------------

        $File = Get-Item -LiteralPath $FilePath

        $Meta.SizeMB = [math]::Round(
            ($File.Length / 1MB),
            3
        )

        # ------------------------------------------------
        # FFPROBE
        # ------------------------------------------------

        $ProbeOutput = & $FFprobePath `
            -v error `
            -show_entries format=duration,bit_rate `
            -show_entries stream=codec_name,width,height `
            -of json `
            "$FilePath" 2>$null

        if ($ProbeOutput) {

            $JSON = $ProbeOutput | ConvertFrom-Json

            if ($JSON.format.duration) {

                $Meta.Duration = [math]::Round(
                    [double]$JSON.format.duration,
                    2
                )
            }

            if ($JSON.format.bit_rate) {
                $Meta.Bitrate = [int64]$JSON.format.bit_rate
            }

            if ($JSON.streams) {

                $VideoStream = $JSON.streams |
                    Where-Object {
                        $_.codec_name -and
                        $_.width -and
                        $_.height
                    } |
                    Select-Object -First 1

                if ($VideoStream) {

                    $Meta.Codec = $VideoStream.codec_name
                    $Meta.Width = $VideoStream.width
                    $Meta.Height = $VideoStream.height
                }
            }
        }

    }
    catch {

        Write-WorkerLog `
            -Worker $Worker `
            -Level WARN `
            -Message "Metadata collection failed: $FilePath"

        Write-WorkerError `
            -Worker $Worker `
            -Message "$FilePath :: $($_.Exception.Message)"
    }

    return $Meta
}

# =======================================================
# MOVE VIDEO + RECORD ID
# =======================================================

function Move-WithID {
    param(
        [Parameter(Mandatory = $true)][string]$Video,
        [Parameter(Mandatory = $true)][string]$DestFolder
    )

    if (-not (Test-Path -LiteralPath $Video -PathType Leaf)) {
        throw "MEDIA_SOURCE_MISSING: $Video"
    }

    New-Item -ItemType Directory -Force -Path $DestFolder -ErrorAction Stop | Out-Null
    $RecordID = Get-OrCreateMediaRecordId -FilePath $Video
    $Name = [System.IO.Path]::GetFileName($Video)
    $DestinationVideo = Join-Path $DestFolder $Name

    if (Test-Path -LiteralPath $DestinationVideo) {
        $Base = [System.IO.Path]::GetFileNameWithoutExtension($Name)
        $Ext = [System.IO.Path]::GetExtension($Name)
        $DestinationVideo = Join-Path $DestFolder ("{0}_{1}{2}" -f $Base, $RecordID.Substring(0, [Math]::Min(8, $RecordID.Length)), $Ext)
    }

    Move-Item -LiteralPath $Video -Destination $DestinationVideo -ErrorAction Stop

    $DestinationSidecar = "$DestinationVideo.recordid"
    $TempSidecar = "$DestinationSidecar.$([guid]::NewGuid().ToString('N')).tmp"
    try {
        [System.IO.File]::WriteAllText($TempSidecar, $RecordID, (New-Object System.Text.UTF8Encoding($false)))
        Move-Item -LiteralPath $TempSidecar -Destination $DestinationSidecar -Force -ErrorAction Stop
        $SourceSidecar = "$Video.recordid"
        if (Test-Path -LiteralPath $SourceSidecar -PathType Leaf) {
            Remove-Item -LiteralPath $SourceSidecar -Force -ErrorAction Stop
        }
    }
    finally {
        if (Test-Path -LiteralPath $TempSidecar -PathType Leaf) {
            Remove-Item -LiteralPath $TempSidecar -Force -ErrorAction SilentlyContinue
        }
    }

    if (-not (Test-Path -LiteralPath $DestinationVideo -PathType Leaf) -or
        -not (Test-Path -LiteralPath $DestinationSidecar -PathType Leaf)) {
        throw "MEDIA_QUARANTINE_MOVE_VERIFICATION_FAILED: $DestinationVideo"
    }

    Write-WorkerLog -Worker $Worker -Level WARN -Message "MEDIA_QUARANTINED record_id=$RecordID path=$DestinationVideo"
    return $DestinationVideo
}

# =======================================================
# SPEED PROCESSING
# =======================================================

function Speed-Video {

    param(
        [Parameter(Mandatory = $true)]
        [string]$SourcePath
    )

    $Extension = [System.IO.Path]::GetExtension($SourcePath)

    $Name = [System.IO.Path]::GetFileNameWithoutExtension(
        $SourcePath
    )

    $OutputPath = Join-Path `
        $OutputDirectory `
        ($Name + $Extension)

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "Speed processing: $SourcePath"

    $Arguments = @(
        "-y"
        "-threads", "0"

        "-i", $SourcePath

        "-map", "0:v:0?"
        "-map", "0:a?"

        "-vf", "scale='min(1920,iw)':-2,setpts=0.5*PTS"
        "-af", "atempo=2.0"

        "-c:v", "libx264"
        "-preset", "fast"
        "-crf", "28"

        "-pix_fmt", "yuv420p"
        "-movflags", "+faststart"
        "-tune", "fastdecode"
        "-max_muxing_queue_size", "1024"

        "-c:a", "aac"
        "-b:a", "64k"

        "-loglevel", "error"

        $OutputPath
    )

    $script:LastFFmpegError = $null
    $FFmpegOutput = @(& $FFmpegPath @Arguments 2>&1)
    $FFmpegExitCode = $LASTEXITCODE

    if ($FFmpegExitCode -ne 0) {
        $script:LastFFmpegError = (($FFmpegOutput | ForEach-Object { [string]$_ }) -join " ").Trim()
        if ([string]::IsNullOrWhiteSpace($script:LastFFmpegError)) {
            $script:LastFFmpegError = "FFMPEG_EXIT_CODE_$FFmpegExitCode"
        }
        Write-WorkerError -Worker $Worker -Message "FFMPEG_SPEED_FAILED | File=$SourcePath | ExitCode=$FFmpegExitCode | $script:LastFFmpegError"
        if (Test-Path -LiteralPath $OutputPath -PathType Leaf) {
            Remove-Item -LiteralPath $OutputPath -Force -ErrorAction SilentlyContinue
        }
        return $null
    }

    if (-not (Test-Path -LiteralPath $OutputPath -PathType Leaf)) {
        return $null
    }

    $Item = Get-Item -LiteralPath $OutputPath -ErrorAction Stop
    if ($Item.Length -le 0) {
        Remove-Item -LiteralPath $OutputPath -Force -ErrorAction SilentlyContinue
        return $null
    }

    return $OutputPath
}

# =======================================================
# VIDEO FILE DISCOVERY
# =======================================================

try {

    $Files = Get-ChildItem `
        -LiteralPath $InputPath `
        -File `
        -Recurse `
        -ErrorAction SilentlyContinue |
        Where-Object {

            # Common runtime owns the canonical video extension list.
            # .d.ts must never be treated as a video.
            (Test-IsVideoFile -Path $_.FullName) -and
            ($_.Name -notmatch '\.d\.ts$')

        }

}
catch {

    Fail-WorkerExecution `
        -Worker $Worker `
        -Error "Unable to enumerate speed input: $($_.Exception.Message)"

    exit 1
}

$Processed = 0
$Success = 0
$Failed = 0
$StageRecords = New-Object System.Collections.ArrayList

Write-WorkerLog `
    -Worker $Worker `
    -Level INFO `
    -Message "Video files detected: $($Files.Count)"

# =======================================================
# EMPTY INPUT
# =======================================================

if ($Files.Count -eq 0) {

    Write-WorkerLog `
        -Worker $Worker `
        -Level INFO `
        -Message "No video files available for speed processing."

    Complete-Worker `
        -Worker $Worker `
        -Result "EMPTY" `
        -Data @{
            processed = 0
            success   = 0
            failed    = 0
            records   = @()
        }

    exit 0
}

# =======================================================
# MAIN PROCESSING LOOP
# =======================================================

foreach ($File in $Files) {

    $Status = "FAILED"
    $IntegrityCheck = "ERROR"
    $OutputPath = ""
    $Ratio = 0
    $RecordID = $null

    $OriginalMetadata = $null
    $OutputMetadata = $null
    $FileError = $null
    $RegistryWritten = $false

    try {

        $Processed++

        Write-WorkerLog `
            -Worker $Worker `
            -Level INFO `
            -Message "Processing: $($File.FullName)"

        # ------------------------------------------------
        # RECORD ID FIRST: every attempted file gets a durable identity.
        # ------------------------------------------------
        $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName
        $IDFile = "$($File.FullName).recordid"

        # ------------------------------------------------
        # ORIGINAL METADATA
        # ------------------------------------------------
        $OriginalMetadata = Get-VideoMetadata -FilePath $File.FullName

        # ------------------------------------------------
        # SPEED PROCESSING
        # ------------------------------------------------

        $OutputPath = Speed-Video `
            -SourcePath $File.FullName

        if ($OutputPath -and
            (Test-Path -LiteralPath $OutputPath)) {

            # --------------------------------------------
            # OUTPUT INTEGRITY
            # --------------------------------------------

            $TestOutput = @(& $FFmpegPath `
                -v error `
                -i "$OutputPath" `
                -f null - 2>&1)
            $ValidationExitCode = $LASTEXITCODE

            if (
                $ValidationExitCode -eq 0 -and
                [string]::IsNullOrWhiteSpace(($TestOutput -join "`n"))
            ) {

                $IntegrityCheck = "OK"
            }

            # --------------------------------------------
            # OUTPUT METADATA
            # --------------------------------------------

            $OutputMetadata = Get-VideoMetadata `
                -FilePath $OutputPath

            # --------------------------------------------
            # SIZE RATIO
            # --------------------------------------------

            if ($OriginalMetadata.SizeMB -gt 0) {

                $Ratio = 100 * (
                    (
                        $OriginalMetadata.SizeMB -
                        $OutputMetadata.SizeMB
                    ) /
                    $OriginalMetadata.SizeMB
                )
            }

            $Ratio = [math]::Round(
                $Ratio,
                2
            )

            # --------------------------------------------
            # OUTPUT VALIDATION
            # --------------------------------------------

            $OutputItem = Get-Item `
                -LiteralPath $OutputPath

            if (
                $OutputItem.Length -gt 0 -and
                $IntegrityCheck -eq "OK"
            ) {

                $Status = "SUCCESS"
                $Success++

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level SUCCESS `
                    -Message "SPEED SUCCESS: $OutputPath"

                # ----------------------------------------
                # Transfer identity before deleting the source.
                # If the sidecar transfer fails, keep the original intact.
                $OutputRecord = "$OutputPath.recordid"
                if (Test-Path -LiteralPath $IDFile -PathType Leaf) {
                    Move-Item -LiteralPath $IDFile -Destination $OutputRecord -Force -ErrorAction Stop
                }
                else {
                    throw "MEDIA_RECORD_SIDECAR_MISSING_AFTER_PROCESSING: $IDFile"
                }

                if (Test-Path -LiteralPath $File.FullName -PathType Leaf) {
                    Remove-Item -LiteralPath $File.FullName -Force -ErrorAction Stop
                }

                Write-WorkerLog -Worker $Worker -Level INFO -Message "Record ID transferred and source retired: $RecordID"

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level INFO `
                    -Message "Speed completed successfully for RecordID=$RecordID"

            }
            else {

                $Failed++

                Write-WorkerLog `
                    -Worker $Worker `
                    -Level WARN `
                    -Message "Speed output failed validation: $($File.FullName)"

                $FileError = "OUTPUT_VALIDATION_FAILED"
                Write-WorkerError `
                    -Worker $Worker `
                    -Message "$($File.FullName) :: output validation failed"

                if (Test-Path -LiteralPath $File.FullName) {

                    $OutputPath = Move-WithID `
                        -Video $File.FullName `
                        -DestFolder $ReviewFailedDirectory
                }

                if (Test-Path -LiteralPath $OutputPath) {

                    Remove-Item `
                        -LiteralPath $OutputPath `
                        -Force
                }
            }

        }
        else {

            $Failed++

            Write-WorkerLog `
                -Worker $Worker `
                -Level WARN `
                -Message "Speed processing failed: $($File.FullName)"

            $FileError = if ($script:LastFFmpegError) { $script:LastFFmpegError } else { "FFMPEG_SPEED_PROCESSING_FAILED" }
            Write-WorkerError `
                -Worker $Worker `
                -Message "$($File.FullName) :: FFmpeg speed processing failed"

            if (Test-Path -LiteralPath $File.FullName) {

                $OutputPath = Move-WithID `
                    -Video $File.FullName `
                    -DestFolder $ReviewFailedDirectory
            }

            $OutputMetadata = [ordered]@{
                SHA256  = ""
                SizeMB  = 0
                Duration = 0
                Bitrate = 0
                Width   = 0
                Height  = 0
                Codec   = ""
            }

            $Ratio = 0
        }

        # ------------------------------------------------
        # REGISTRY RECORD
        # ------------------------------------------------

        if (-not $OutputMetadata) {

            $OutputMetadata = [ordered]@{
                SHA256  = ""
                SizeMB  = 0
                Duration = 0
                Bitrate = 0
                Width   = 0
                Height  = 0
                Codec   = ""
            }
        }

        $SpeedID = [guid]::NewGuid()

        $RegistryEntry = [pscustomobject][ordered]@{
            RecordID = $RecordID
            SpeedID = ([guid]::NewGuid()).ToString()
            SpeedDate = (Get-Date -Format "yyyy-MM-dd HH:mm:ss")
            FileName = $File.Name
            FullPath = $OutputPath
            SHA256 = $OutputMetadata.SHA256
            SizeMB = $OutputMetadata.SizeMB
            Duration = $OutputMetadata.Duration
            Bitrate = $OutputMetadata.Bitrate
            Width = $OutputMetadata.Width
            Height = $OutputMetadata.Height
            RatioPercent = $Ratio
            IntegrityCheck = $IntegrityCheck
            Status = $Status
        }

        $CsvLines = @($RegistryEntry | ConvertTo-Csv -NoTypeInformation -Delimiter ";")
        if ($CsvLines.Count -gt 1) {
            Add-Content -LiteralPath $RegistryPath -Value $CsvLines[1] -Encoding UTF8
            $RegistryWritten = $true
        }

    }
    catch {

        # ------------------------------------------------
        # IMPORTANT:
        # This is a BUSINESS FILE FAILURE.
        #
        # The worker itself is still alive.
        # Therefore we do NOT call Fail-WorkerExecution here.
        # ------------------------------------------------

        $Failed++

        Write-WorkerLog `
            -Worker $Worker `
            -Level WARN `
            -Message "Business processing failed for: $($File.FullName)"

        $FileError = $_.Exception.Message
        Write-WorkerError `
            -Worker $Worker `
            -Message "$($File.FullName) :: $($_.Exception.Message)"

        Write-WorkerIntervention `
            -Worker $Worker `
            -Message "VIDEO_SPEED_FILE_FAILURE | File=$($File.FullName)"

        try {
            if (Test-Path -LiteralPath $File.FullName -PathType Leaf) {
                if ([string]::IsNullOrWhiteSpace([string]$RecordID)) {
                    $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName
                }
                $OutputPath = Move-WithID -Video $File.FullName -DestFolder $ReviewFailedDirectory
            }
        }
        catch {
            Write-WorkerError -Worker $Worker -Message "SPEED_QUARANTINE_FAILED | File=$($File.FullName) | $($_.Exception.Message)"
        }
    }

    if (-not $RegistryWritten) {
        try {
            if ([string]::IsNullOrWhiteSpace([string]$RecordID) -and
                (Test-Path -LiteralPath $File.FullName -PathType Leaf)) {
                $RecordID = Get-OrCreateMediaRecordId -FilePath $File.FullName
            }

            $FallbackEntry = [pscustomobject][ordered]@{
                RecordID = $RecordID
                SpeedID = ([guid]::NewGuid()).ToString()
                SpeedDate = [datetime]::UtcNow.ToString("yyyy-MM-dd HH:mm:ss")
                FileName = $File.Name
                FullPath = $OutputPath
                SHA256 = ""
                SizeMB = 0
                Duration = 0
                Bitrate = 0
                Width = 0
                Height = 0
                RatioPercent = 0
                IntegrityCheck = "ERROR"
                Status = "FAILED"
            }
            $FallbackCsv = @($FallbackEntry | ConvertTo-Csv -NoTypeInformation -Delimiter ";")
            if ($FallbackCsv.Count -gt 1) {
                Add-Content -LiteralPath $RegistryPath -Value $FallbackCsv[1] -Encoding UTF8
                $RegistryWritten = $true
            }
        }
        catch {
            Write-WorkerError -Worker $Worker -Message "REGISTRY_WRITE_FAILED | RecordID=$RecordID | $($_.Exception.Message)"
        }
    }

    $SignalMeta = if ($OutputMetadata -and -not [string]::IsNullOrWhiteSpace([string]$OutputMetadata.SHA256)) { $OutputMetadata } else { $OriginalMetadata }
    $SignalMetadata = @{
        size_mb = if ($SignalMeta) { $SignalMeta.SizeMB } else { $null }
        duration_seconds = if ($SignalMeta) { $SignalMeta.Duration } else { $null }
        resolution = if ($SignalMeta -and $SignalMeta.Width -and $SignalMeta.Height) { @{ width = $SignalMeta.Width; height = $SignalMeta.Height } } else { $null }
        video_codec = if ($SignalMeta) { $SignalMeta.Codec } else { $null }
        bitrate_kbps = if ($SignalMeta) { [math]::Round(([double]$SignalMeta.Bitrate / 1000), 2) } else { $null }
        sha256 = if ($SignalMeta) { $SignalMeta.SHA256 } else { $null }
    }
    [void]$StageRecords.Add([ordered]@{
        file = $File.Name; source = $File.FullName; destination = $OutputPath
        outcome = $Status; error = $FileError; record_id = $RecordID
        metadata = $SignalMetadata
        operation = @{ ratio_percent = $Ratio; integrity_check = $IntegrityCheck }
    })
}

# =======================================================
# FINAL BUSINESS RESULT
# =======================================================

if ($Failed -eq 0 -and $Success -gt 0) {

    $BusinessResult = "SUCCESS"

}
elseif ($Success -gt 0 -and $Failed -gt 0) {

    $BusinessResult = "PARTIAL"

}
else {

    $BusinessResult = "FAILED"
}

# =======================================================
# COMPLETE WORKER
# =======================================================

Complete-Worker `
    -Worker $Worker `
    -Result $BusinessResult `
    -Data @{
        processed = $Processed
        success   = $Success
        failed    = $Failed
        records   = @($StageRecords.ToArray())
        registry  = $RegistryPath
        input     = $InputPath
        output    = $OutputDirectory
        review_failed = $ReviewFailedDirectory
    }

exit 0
'@

    $worker.runtime = @'
# ============================================================
# KAYA / ELMIDOR NEXUS
# WORKER RUNTIME
# ============================================================
#
# Central runtime contract for all Personal OS workers.
#
# Responsibilities:
#   - Resolve Nexus context
#   - Resolve KAYA root
#   - Resolve Personal OS root
#   - Resolve service / worker paths
#   - Initialize worker runtime
#   - Generate execution identity
#   - Centralize logs
#   - Centralize JSON I/O
#   - Centralize lifecycle signals
#   - Separate execution_state from business result
#   - Provide common media helpers
#
# Execution lifecycle:
#   STARTING
#   RUNNING
#   COMPLETED
#   FAILED
#
# Business result:
#   SUCCESS
#   FAILED
#   PARTIAL
#   EMPTY
#   SKIPPED
#
# IMPORTANT:
#   execution_state = did the worker execute correctly?
#   result         = what happened to the business operation?
#
# ============================================================

$ErrorActionPreference = "Stop"

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$PSDefaultParameterValues['Out-File:Encoding'] = 'utf8'

$script:WorkerRuntimeVersion = "1.1.0"

$script:ValidExecutionStates = @(
    "STARTING",
    "RUNNING",
    "COMPLETED",
    "FAILED"
)

$script:ValidResults = @(
    "SUCCESS",
    "FAILED",
    "PARTIAL",
    "EMPTY",
    "SKIPPED"
)

$script:CurrentWorkerRuntime = $null


# ============================================================
# CONTEXT
# ============================================================

function Resolve-NexusContext {

    param(
        [string]$ContextPath = ""
    )

    if ([string]::IsNullOrWhiteSpace($ContextPath)) {
        $ContextPath = $env:NEXUS_CONTEXT_PATH
    }

    if ([string]::IsNullOrWhiteSpace($ContextPath)) {
        throw "NEXUS_CONTEXT_PATH is not configured."
    }

    $ContextPath = [System.IO.Path]::GetFullPath($ContextPath)

    if (-not (Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
        throw "NEXUS_CONTEXT_PATH does not exist: $ContextPath"
    }

    try {
        $RawContext = Get-Content `
            -LiteralPath $ContextPath `
            -Raw `
            -Encoding UTF8

        $Context = $RawContext | ConvertFrom-Json

        if ($null -eq $Context) {
            throw "Context JSON resolved to null."
        }

        return $Context
    }
    catch {
        throw "Unable to load Nexus context '$ContextPath': $($_.Exception.Message)"
    }
}


# ============================================================
# KAYA ROOT
# ============================================================

function Resolve-KayaRoot {

    param(
        [Parameter(Mandatory)]
        [object]$Context
    )

    $Root = $null

    if ($Context.PATHS -and $Context.PATHS.ROOT) {
        $Root = $Context.PATHS.ROOT
    }
    elseif ($Context.ROOT) {
        $Root = $Context.ROOT
    }
    elseif ($Context.root) {
        $Root = $Context.root
    }

    if ([string]::IsNullOrWhiteSpace($Root)) {
        throw "KAYA root could not be resolved from Nexus context."
    }

    try {
        $Root = [System.IO.Path]::GetFullPath($Root)
    }
    catch {
        throw "Invalid KAYA root path: $Root"
    }

    if (-not (Test-Path -LiteralPath $Root -PathType Container)) {
        throw "KAYA root does not exist: $Root"
    }

    return $Root
}


# ============================================================
# PERSONAL OS ROOT
# ============================================================

function Resolve-PersonalOSRoot {

    param(
        [Parameter(Mandatory)]
        [string]$KayaRoot
    )

    $PersonalOSRoot = Join-Path `
        $KayaRoot `
        "ENTITY\PROFILE\PERSONAL-OS"

    return [System.IO.Path]::GetFullPath($PersonalOSRoot)
}


# ============================================================
# SERVICE RESOLUTION
# ============================================================

function Resolve-WorkerService {

    param(
        [Parameter(Mandatory)]
        [string]$Worker,

        [string]$Service = ""
    )

    if (-not [string]::IsNullOrWhiteSpace($Service)) {
        return $Service
    }

    #
    # Current media workers follow video.<stage>.
    # This keeps old workers compatible while still allowing
    # future workers to explicitly provide their service.
    #

    if ($Worker -match "^video\.") {
        return "media"
    }

    return "personal-os"
}


# ============================================================
# WORKER PATHS
# ============================================================

function Resolve-WorkerPaths {

    param(
        [Parameter(Mandatory)]
        [string]$Worker,

        [Parameter(Mandatory)]
        [string]$PersonalOSRoot,

        [string]$Service = ""
    )

    $Service = Resolve-WorkerService `
        -Worker $Worker `
        -Service $Service

    $SystemRoot = Join-Path `
        $PersonalOSRoot `
        "SYSTEM"

    $ConstitutionRoot = Join-Path `
        $SystemRoot `
        "constitution"

    $ServicesRoot = Join-Path `
        $PersonalOSRoot `
        "SERVICES"

    $ServiceRoot = Join-Path `
        $ServicesRoot `
        $Service

    $WorkerRoot = Join-Path `
        $ServiceRoot `
        "workers"

    $WorkspaceRoot = Join-Path `
        $PersonalOSRoot `
        "WORKSPACES"

    $ServiceWorkspaceRoot = Join-Path `
        $WorkspaceRoot `
        $Service

    $DataRoot = Join-Path `
        $PersonalOSRoot `
        "DATA"

    $ServiceDataRoot = Join-Path `
        $DataRoot `
        $Service

    $LogRoot = Join-Path `
        $PersonalOSRoot `
        "LOGS"

    $ServiceLogRoot = Join-Path `
        $LogRoot `
        "services"

    $ErrorLogRoot = Join-Path `
        $LogRoot `
        "errors"

    $AuditLogRoot = Join-Path `
        $LogRoot `
        "audit"

    #
    # Service signal directory.
    #
    # For media:
    #   DATA\media\signals
    #

    $ServiceSignalRoot = Join-Path `
        $ServiceDataRoot `
        "signals"

    #
    # Media namespace.
    #
    # These paths are only meaningful when Service = media,
    # but exposing them through the common runtime prevents
    # individual workers from rebuilding the same structure.
    #

    $MediaWorkspaceRoot = $ServiceWorkspaceRoot
    $MediaDataRoot = $ServiceDataRoot

    $MediaInput = Join-Path `
        $MediaWorkspaceRoot `
        "input"

    $MediaRepair = Join-Path `
        $MediaWorkspaceRoot `
        "repair"

    $MediaSpeed = Join-Path `
        $MediaWorkspaceRoot `
        "speed"

    $MediaCompress = Join-Path `
        $MediaWorkspaceRoot `
        "compress"

    $MediaReview = Join-Path `
        $MediaWorkspaceRoot `
        "review"

    $MediaOutput = Join-Path `
        $MediaWorkspaceRoot `
        "output"

    $MediaSkip = Join-Path `
        $MediaWorkspaceRoot `
        "skip"

    $MediaRegistry = Join-Path `
        $MediaDataRoot `
        "registry"

    $MediaMeta = Join-Path `
        $MediaDataRoot `
        "meta"

    $MediaSignals = Join-Path `
        $MediaDataRoot `
        "signals"

    $MediaAnalysis = Join-Path `
        $MediaDataRoot `
        "analysis"

    $MediaPayloads = Join-Path `
        $MediaDataRoot `
        "payloads"

    #
    # Standard signal filename.
    #
    # video.audit -> video_audit.done
    # video.repair -> video_repair.done
    #

    $SignalName = $Worker `
        -replace '[^A-Za-z0-9_-]', '_'

    $SignalPath = Join-Path `
        $ServiceSignalRoot `
        "$SignalName.done"

    return [pscustomobject]@{

        # ------------------------------
        # Core
        # ------------------------------

        Worker              = $Worker
        Service             = $Service

        PersonalOSRoot      = $PersonalOSRoot
        SystemRoot          = $SystemRoot
        ConstitutionRoot    = $ConstitutionRoot

        ServicesRoot        = $ServicesRoot
        ServiceRoot         = $ServiceRoot
        WorkerRoot          = $WorkerRoot

        WorkspaceRoot       = $WorkspaceRoot
        ServiceWorkspaceRoot = $ServiceWorkspaceRoot

        DataRoot            = $DataRoot
        ServiceDataRoot     = $ServiceDataRoot

        # ------------------------------
        # Logs
        # ------------------------------

        LogRoot             = $LogRoot
        ServiceLogRoot      = $ServiceLogRoot
        ErrorLogRoot        = $ErrorLogRoot
        AuditLogRoot        = $AuditLogRoot

        # ------------------------------
        # Signals
        # ------------------------------

        ServiceSignalRoot   = $ServiceSignalRoot
        Signal              = $SignalPath
        SignalPath          = $SignalPath

        # ------------------------------
        # Media
        # ------------------------------

        MediaRoot           = $ServiceRoot
        MediaWorkspaceRoot  = $MediaWorkspaceRoot
        MediaDataRoot       = $MediaDataRoot

        MediaInput          = $MediaInput
        MediaRepair         = $MediaRepair
        MediaSpeed          = $MediaSpeed
        MediaCompress       = $MediaCompress
        MediaReview         = $MediaReview
        MediaOutput         = $MediaOutput
        MediaSkip           = $MediaSkip

        MediaRegistry       = $MediaRegistry
        MediaMeta           = $MediaMeta
        MediaSignals        = $MediaSignals
        MediaAnalysis       = $MediaAnalysis
        MediaPayloads       = $MediaPayloads
    }
}


# ============================================================
# DIRECTORY INITIALIZATION
# ============================================================

function Ensure-WorkerDirectories {

    param(
        [object]$Paths,

        [object]$Worker,

        [string[]]$AdditionalPaths = @()
    )

    #
    # Allow either:
    #
    #   Ensure-WorkerDirectories -Paths $Worker.Paths
    #
    # or:
    #
    #   Ensure-WorkerDirectories -Worker $Worker
    #

    if ($null -eq $Paths -and $null -ne $Worker) {
        $Runtime = Resolve-WorkerReference -Worker $Worker
        $Paths = $Runtime.Paths
    }

    if ($null -eq $Paths) {
        throw "Worker paths are required."
    }

    $Directories = @(
        $Paths.SystemRoot
        $Paths.ConstitutionRoot
        $Paths.ServiceRoot
        $Paths.WorkerRoot

        $Paths.WorkspaceRoot
        $Paths.ServiceWorkspaceRoot

        $Paths.DataRoot
        $Paths.ServiceDataRoot

        $Paths.LogRoot
        $Paths.ServiceLogRoot
        $Paths.ErrorLogRoot
        $Paths.AuditLogRoot

    )

    #
    # Media directories are created only for media workers.
    #

    if ($Paths.Service -eq "media") {

        $Directories += @(
            $Paths.MediaInput
            $Paths.MediaRepair
            $Paths.MediaSpeed
            $Paths.MediaCompress
            $Paths.MediaReview
            $Paths.MediaOutput
            $Paths.MediaSkip

            $Paths.MediaRegistry
            $Paths.MediaMeta
            $Paths.MediaSignals
            $Paths.MediaAnalysis
            $Paths.MediaPayloads
        )
    }

    if ($AdditionalPaths) {
        $Directories += $AdditionalPaths
    }

    foreach ($Directory in $Directories) {

        if ([string]::IsNullOrWhiteSpace($Directory)) {
            continue
        }

        if (-not (Test-Path -LiteralPath $Directory -PathType Container)) {

            New-Item `
                -ItemType Directory `
                -Path $Directory `
                -Force `
                | Out-Null
        }
    }
}


# ============================================================
# EXECUTION ID
# ============================================================

function New-WorkerExecutionId {

    return ([guid]::NewGuid().ToString("N"))
}


# ============================================================
# SAFE FILE NAME
# ============================================================

function ConvertTo-SafeWorkerFileName {

    param(
        [Parameter(Mandatory)]
        [string]$Value
    )

    return (
        $Value -replace '[^A-Za-z0-9._-]', '_'
    )
}


# ============================================================
# WORKER RUNTIME INITIALIZATION
# ============================================================

function New-WorkerRuntime {

    param(
        [Parameter(Mandatory)]
        [string]$Worker,

        [string]$Service = "",

        [string]$Stage = "",

        [string]$ContextPath = "",

        [string]$PersonalOSRoot = "",

        [string]$ExecutionId = ""
    )

    if ([string]::IsNullOrWhiteSpace($ExecutionId)) {
        $ExecutionId = New-WorkerExecutionId
    }

    $Context = Resolve-NexusContext `
        -ContextPath $ContextPath

    $ResolvedContextPath = $env:NEXUS_CONTEXT_PATH

    if (-not [string]::IsNullOrWhiteSpace($ContextPath)) {
        $ResolvedContextPath = $ContextPath
    }

    $KayaRoot = Resolve-KayaRoot `
        -Context $Context

    if ([string]::IsNullOrWhiteSpace($PersonalOSRoot)) {

        $PersonalOSRoot = Resolve-PersonalOSRoot `
            -KayaRoot $KayaRoot
    }
    else {
        $PersonalOSRoot = [System.IO.Path]::GetFullPath(
            $PersonalOSRoot
        )
    }

    if (-not (Test-Path -LiteralPath $PersonalOSRoot -PathType Container)) {
        throw "Personal OS root does not exist: $PersonalOSRoot"
    }

    $Service = Resolve-WorkerService `
        -Worker $Worker `
        -Service $Service

    $Paths = Resolve-WorkerPaths `
        -Worker $Worker `
        -PersonalOSRoot $PersonalOSRoot `
        -Service $Service

    Ensure-WorkerDirectories `
        -Paths $Paths

    $SafeWorker = ConvertTo-SafeWorkerFileName `
        -Value $Worker

    $SafeExecutionId = ConvertTo-SafeWorkerFileName `
        -Value $ExecutionId

    #
    # One stable log file per worker execution.
    #
    # This prevents a single execution from scattering
    # messages across dozens of timestamped files.
    #

    $LogPaths = [pscustomobject]@{

        Service = Join-Path `
            $Paths.ServiceLogRoot `
            "$SafeWorker.log"

        Error = Join-Path `
            $Paths.ErrorLogRoot `
            "$SafeWorker.error.log"

        Audit = Join-Path `
            $Paths.AuditLogRoot `
            "$SafeWorker.audit.log"

        Intervention = Join-Path `
            $Paths.AuditLogRoot `
            "$SafeWorker.intervention.log"
    }

    return [pscustomobject]@{

        RuntimeVersion = $script:WorkerRuntimeVersion

        Worker         = $Worker
        Service        = $Service
        Stage          = $Stage

        ExecutionId    = $ExecutionId
        ParentExecutionId = [string]$env:NEXUS_PARENT_EXECUTION_ID
        CommandId = [string]$env:NEXUS_COMMAND_ID

        ContextPath    = $ResolvedContextPath
        KayaRoot       = $KayaRoot
        PersonalOSRoot = $PersonalOSRoot

        Paths          = $Paths
        LogPaths       = $LogPaths

        SignalPath     = $Paths.SignalPath

        StartedAt      = [datetime]::UtcNow

        ExecutionState = "STARTING"
        Result         = $null
    }
}


# ============================================================
# PUBLIC INITIALIZER
# ============================================================

function Initialize-WorkerRuntime {

    param(
        [Parameter(Mandatory)]
        [Alias("Name")]
        [string]$Worker,

        [string]$Service = "",

        [string]$Stage = "",

        [string]$ContextPath = "",

        [string]$PersonalOSRoot = "",

        [string]$ExecutionId = ""
    )

    $Runtime = New-WorkerRuntime `
        -Worker $Worker `
        -Service $Service `
        -Stage $Stage `
        -ContextPath $ContextPath `
        -PersonalOSRoot $PersonalOSRoot `
        -ExecutionId $ExecutionId

    $Runtime.ExecutionState = "RUNNING"

    $script:CurrentWorkerRuntime = $Runtime

    return $Runtime
}


# ============================================================
# BACKWARD COMPATIBILITY
# ============================================================

function Initialize-Worker {

    param(
        [Parameter(Mandatory)]
        [Alias("Name")]
        [string]$Worker,

        [string]$Service = "",

        [string]$Stage = "",

        [string]$ContextPath = "",

        [string]$PersonalOSRoot = "",

        [string]$ExecutionId = ""
    )

    return Initialize-WorkerRuntime `
        -Worker $Worker `
        -Service $Service `
        -Stage $Stage `
        -ContextPath $ContextPath `
        -PersonalOSRoot $PersonalOSRoot `
        -ExecutionId $ExecutionId
}


function Initialize-WorkerContext {

    param(
        [Parameter(Mandatory)]
        [Alias("Name")]
        [string]$Worker,

        [string]$Service = "",

        [string]$Stage = "",

        [string]$ContextPath = "",

        [string]$PersonalOSRoot = "",

        [string]$ExecutionId = ""
    )

    return Initialize-WorkerRuntime `
        -Worker $Worker `
        -Service $Service `
        -Stage $Stage `
        -ContextPath $ContextPath `
        -PersonalOSRoot $PersonalOSRoot `
        -ExecutionId $ExecutionId
}


# ============================================================
# WORKER REFERENCE
# ============================================================

function Resolve-WorkerReference {

    param(
        [Parameter(Mandatory)]
        [object]$Worker
    )

    #
    # Already initialized runtime object.
    #

    if (
        $Worker.PSObject.Properties["Paths"] -and
        $Worker.PSObject.Properties["Worker"] -and
        $Worker.PSObject.Properties["ExecutionId"]
    ) {
        return $Worker
    }

    #
    # Worker name.
    #

    if ($Worker -is [string]) {

        if (
            $null -ne $script:CurrentWorkerRuntime -and
            $script:CurrentWorkerRuntime.Worker -eq $Worker
        ) {
            return $script:CurrentWorkerRuntime
        }

        #
        # Fallback reference for older workers that pass only
        # the worker name into logging functions.
        #

        $Context = Resolve-NexusContext
        $KayaRoot = Resolve-KayaRoot -Context $Context
        $PersonalOSRoot = Resolve-PersonalOSRoot -KayaRoot $KayaRoot

        $Service = Resolve-WorkerService `
            -Worker $Worker

        $Paths = Resolve-WorkerPaths `
            -Worker $Worker `
            -PersonalOSRoot $PersonalOSRoot `
            -Service $Service

        Ensure-WorkerDirectories `
            -Paths $Paths

        return [pscustomobject]@{
            RuntimeVersion = $script:WorkerRuntimeVersion
            Worker         = $Worker
            Service        = $Service
            Stage          = ""
            ExecutionId    = ""
            ContextPath    = $env:NEXUS_CONTEXT_PATH
            KayaRoot       = $KayaRoot
            PersonalOSRoot = $PersonalOSRoot
            Paths          = $Paths
            SignalPath     = $Paths.SignalPath
        }
    }

    throw "Invalid worker runtime reference."
}


# ============================================================
# LOG PATH
# ============================================================

function Get-WorkerLogPath {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [ValidateSet(
            "SERVICE",
            "ERROR",
            "AUDIT",
            "INTERVENTION"
        )]
        [string]$Type = "SERVICE",

        [object]$Paths = $null
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    if ($null -eq $Paths) {
        $Paths = $Runtime.Paths
    }

    #
    # Stable execution log.
    #

    if (
        $Runtime.PSObject.Properties["LogPaths"] -and
        $Runtime.LogPaths
    ) {

        switch ($Type) {

            "SERVICE" {
                return $Runtime.LogPaths.Service
            }

            "ERROR" {
                return $Runtime.LogPaths.Error
            }

            "AUDIT" {
                return $Runtime.LogPaths.Audit
            }

            "INTERVENTION" {
                return $Runtime.LogPaths.Intervention
            }
        }
    }

    #
    # Fallback for a name-only worker reference.
    #

    $SafeWorker = ConvertTo-SafeWorkerFileName `
        -Value $Runtime.Worker

    switch ($Type) {

        "SERVICE" {
            return Join-Path `
                $Paths.ServiceLogRoot `
                "$SafeWorker.log"
        }

        "ERROR" {
            return Join-Path `
                $Paths.ErrorLogRoot `
                "$SafeWorker.error.log"
        }

        "AUDIT" {
            return Join-Path `
                $Paths.AuditLogRoot `
                "$SafeWorker.audit.log"
        }

        "INTERVENTION" {
            return Join-Path `
                $Paths.AuditLogRoot `
                "$SafeWorker.intervention.log"
        }
    }
}


# ============================================================
# NORMAL LOG
# ============================================================

function Write-WorkerLog {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [string]$Message,

        [ValidateSet(
            "INFO",
            "SUCCESS",
            "WARN",
            "DEBUG"
        )]
        [string]$Level = "INFO"
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $Path = Get-WorkerLogPath `
        -Worker $Runtime `
        -Type SERVICE

    $Timestamp = [datetime]::UtcNow.ToString(
        "o"
    )

    $Line = "[$Timestamp] [$Level] $Message"

    Add-Content `
        -LiteralPath $Path `
        -Value $Line `
        -Encoding UTF8

    Write-Host $Line
}


# ============================================================
# ERROR LOG
# ============================================================

function Write-WorkerError {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [string]$Message
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $Path = Get-WorkerLogPath `
        -Worker $Runtime `
        -Type ERROR

    $Timestamp = [datetime]::UtcNow.ToString(
        "o"
    )

    $Line = "[$Timestamp] [ERROR] $Message"

    Add-Content `
        -LiteralPath $Path `
        -Value $Line `
        -Encoding UTF8

    Write-Host $Line
}


# ============================================================
# FATAL ERROR ALIAS
# ============================================================

function Write-WorkerFatal {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [string]$Message
    )

    Write-WorkerError `
        -Worker $Worker `
        -Message $Message
}


# ============================================================
# INTERVENTION LOG
# ============================================================

function Write-WorkerIntervention {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [string]$Message
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $Path = Get-WorkerLogPath `
        -Worker $Runtime `
        -Type INTERVENTION

    $Timestamp = [datetime]::UtcNow.ToString(
        "o"
    )

    $Line = "[$Timestamp] [INTERVENTION] $Message"

    Add-Content `
        -LiteralPath $Path `
        -Value $Line `
        -Encoding UTF8

    Write-Host $Line
}


# ============================================================
# AUDIT LOG
# ============================================================

function Write-WorkerAudit {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [string]$Message
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $Path = Get-WorkerLogPath `
        -Worker $Runtime `
        -Type AUDIT

    $Timestamp = [datetime]::UtcNow.ToString(
        "o"
    )

    $Line = "[$Timestamp] [AUDIT] $Message"

    Add-Content `
        -LiteralPath $Path `
        -Value $Line `
        -Encoding UTF8
}


# ============================================================
# JSON WRITE
# ============================================================

function Write-WorkerJson {

    param(
        [Parameter(Mandatory)]
        [string]$Path,

        [Parameter(Mandatory)]
        [object]$Data,

        [int]$Depth = 20
    )

    $Parent = Split-Path `
        -Parent `
        $Path

    if (
        -not [string]::IsNullOrWhiteSpace($Parent) -and
        -not (Test-Path -LiteralPath $Parent -PathType Container)
    ) {

        New-Item `
            -ItemType Directory `
            -Path $Parent `
            -Force `
            | Out-Null
    }

    $Json = $Data |
        ConvertTo-Json `
            -Depth $Depth

    Set-Content `
        -LiteralPath $Path `
        -Value $Json `
        -Encoding UTF8
}


# ============================================================
# JSON READ
# ============================================================

function Read-WorkerJson {

    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        throw "JSON file does not exist: $Path"
    }

    try {

        return (
            Get-Content `
                -LiteralPath $Path `
                -Raw `
                -Encoding UTF8 |
            ConvertFrom-Json
        )
    }
    catch {

        throw "Unable to read JSON '$Path': $($_.Exception.Message)"
    }
}


# ============================================================
# EXECUTION STATE VALIDATION
# ============================================================

function Test-ExecutionState {

    param(
        [Parameter(Mandatory)]
        [string]$State
    )

    return $script:ValidExecutionStates -contains $State
}


# ============================================================
# RESULT VALIDATION
# ============================================================

function Test-WorkerResult {

    param(
        [Parameter(Mandatory)]
        [string]$Result
    )

    return $script:ValidResults -contains $Result
}


# ============================================================
# SIGNAL PATH
# ============================================================

function Resolve-WorkerSignalPath {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [string]$SignalPath = ""
    )

    if (-not [string]::IsNullOrWhiteSpace($SignalPath)) {
        return [System.IO.Path]::GetFullPath($SignalPath)
    }

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    return $Runtime.SignalPath
}


# ============================================================
# GENERIC SIGNAL WRITER
# ============================================================

function Write-WorkerSignal {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [object]$Signal,

        [string]$SignalPath = ""
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $ResolvedSignalPath = Resolve-WorkerSignalPath `
        -Worker $Runtime `
        -SignalPath $SignalPath

    Write-WorkerJson `
        -Path $ResolvedSignalPath `
        -Data $Signal `
        -Depth 20

    return $ResolvedSignalPath
}


# ============================================================
# COMPLETE WORKER
# ============================================================
#
# IMPORTANT:
#
# A business failure is NOT an execution failure.
#
# Example:
#
# execution_state = COMPLETED
# result         = FAILED
#
# means:
#   the worker executed normally,
#   but the business operation failed.
#
# ============================================================

function Complete-Worker {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [ValidateSet("COMPLETED")]
        [string]$ExecutionState = "COMPLETED",

        [Parameter(Mandatory)]
        [ValidateSet(
            "SUCCESS",
            "FAILED",
            "PARTIAL",
            "EMPTY",
            "SKIPPED"
        )]
        [string]$Result,

        [int]$Processed = 0,

        [int]$Success = 0,

        [int]$Failed = 0,

        [Alias("Extra")]
        [hashtable]$Data = @{},

        [string]$SignalPath = ""
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $Runtime.ExecutionState = $ExecutionState
    $Runtime.Result = $Result

    $ResolvedSignalPath = Resolve-WorkerSignalPath `
        -Worker $Runtime `
        -SignalPath $SignalPath

    $Signal = [ordered]@{

        schema_version = "1.0.0"
        record_type = "MEDIA_WORKER_SIGNAL"
        timestamp = [datetime]::UtcNow.ToString("o")

        worker = $Runtime.Worker
        service = $Runtime.Service
        stage = $Runtime.Stage

        execution_id = $Runtime.ExecutionId
        parent_execution_id = $Runtime.ParentExecutionId
        command_id = $Runtime.CommandId
        runtime_version = $Runtime.RuntimeVersion

        #
        # Lifecycle state.
        #
        execution_state = $ExecutionState

        #
        # Compatibility field.
        #
        status = $ExecutionState

        #
        # Business result.
        #
        result = $Result

        processed = $Processed
        success = $Success
        failed = $Failed
    }

    #
    # Additional worker-specific business data.
    #
    foreach ($Key in $Data.Keys) {

        if (
            $Signal.Contains($Key)
        ) {
            continue
        }

        $Signal[$Key] = $Data[$Key]
    }

    Write-WorkerSignal `
        -Worker $Runtime `
        -Signal $Signal `
        -SignalPath $ResolvedSignalPath
}


# ============================================================
# FAIL WORKER EXECUTION
# ============================================================
#
# This is ONLY for true execution/runtime failures:
#
#   parser failure
#   missing required runtime dependency
#   invalid worker environment
#   unhandled exception
#   impossible initialization
#   worker crash
#
# Business failures must use Complete-Worker instead.
#
# ============================================================

function Fail-WorkerExecution {

    param(
        [Parameter(Mandatory)]
        [object]$Worker,

        [Parameter(Mandatory)]
        [Alias("Error")]
        [string]$ErrorMessage,

        [int]$Processed = 0,

        [int]$Success = 0,

        [int]$Failed = 0,

        [Alias("Extra")]
        [hashtable]$Data = @{},

        [string]$SignalPath = ""
    )

    $Runtime = Resolve-WorkerReference `
        -Worker $Worker

    $Runtime.ExecutionState = "FAILED"
    $Runtime.Result = "FAILED"

    $ResolvedSignalPath = Resolve-WorkerSignalPath `
        -Worker $Runtime `
        -SignalPath $SignalPath

    $Signal = [ordered]@{

        schema_version = "1.0.0"
        record_type = "MEDIA_WORKER_SIGNAL"
        timestamp = [datetime]::UtcNow.ToString("o")

        worker = $Runtime.Worker
        service = $Runtime.Service
        stage = $Runtime.Stage

        execution_id = $Runtime.ExecutionId
        parent_execution_id = $Runtime.ParentExecutionId
        command_id = $Runtime.CommandId
        runtime_version = $Runtime.RuntimeVersion

        execution_state = "FAILED"

        #
        # Compatibility field.
        #
        status = "FAILED"

        result = "FAILED"

        processed = $Processed
        success = $Success
        failed = $Failed

        error = $ErrorMessage
    }

    foreach ($Key in $Data.Keys) {

        if (
            $Signal.Contains($Key)
        ) {
            continue
        }

        $Signal[$Key] = $Data[$Key]
    }

    Write-WorkerSignal `
        -Worker $Runtime `
        -Signal $Signal `
        -SignalPath $ResolvedSignalPath
}


# ============================================================
# MEDIA IDENTITY CONTRACT
# ============================================================
# A media record must never be represented as UNKNOWN. The sidecar
# is the durable identity carried with the file through transitions.
function Get-OrCreateMediaRecordId {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)]
        [string]$FilePath
    )

    if (-not (Test-Path -LiteralPath $FilePath -PathType Leaf)) {
        throw "MEDIA_FILE_NOT_FOUND: $FilePath"
    }

    $SidecarPath = "$FilePath.recordid"
    if (Test-Path -LiteralPath $SidecarPath -PathType Leaf) {
        $Existing = (Get-Content -LiteralPath $SidecarPath -Raw -ErrorAction Stop).Trim()
        if (-not [string]::IsNullOrWhiteSpace($Existing)) {
            return $Existing
        }
    }

    $RecordId = [guid]::NewGuid().ToString()
    $TempPath = "$SidecarPath.$([guid]::NewGuid().ToString('N')).tmp"
    try {
        [System.IO.File]::WriteAllText(
            $TempPath,
            $RecordId,
            (New-Object System.Text.UTF8Encoding($false))
        )
        if (Test-Path -LiteralPath $SidecarPath -PathType Leaf) {
            Remove-Item -LiteralPath $SidecarPath -Force -ErrorAction Stop
        }
        Move-Item -LiteralPath $TempPath -Destination $SidecarPath -ErrorAction Stop
        return $RecordId
    }
    finally {
        if (Test-Path -LiteralPath $TempPath -PathType Leaf) {
            Remove-Item -LiteralPath $TempPath -Force -ErrorAction SilentlyContinue
        }
    }
}

function Write-WorkerJsonlRecord {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][System.Collections.IDictionary]$Record
    )

    $Parent = Split-Path -Parent $Path
    if (-not (Test-Path -LiteralPath $Parent -PathType Container)) {
        New-Item -ItemType Directory -Path $Parent -Force -ErrorAction Stop | Out-Null
    }

    $Line = ($Record | ConvertTo-Json -Depth 30 -Compress) + [Environment]::NewLine
    $Bytes = (New-Object System.Text.UTF8Encoding($false)).GetBytes($Line)
    $Stream = $null
    $LastError = $null

    for ($Attempt = 0; $Attempt -lt 8; $Attempt++) {
        try {
            $Stream = [System.IO.File]::Open(
                $Path,
                [System.IO.FileMode]::Append,
                [System.IO.FileAccess]::Write,
                [System.IO.FileShare]::Read
            )
            $Stream.Write($Bytes, 0, $Bytes.Length)
            $Stream.Flush()
            return
        }
        catch {
            $LastError = $_
            Start-Sleep -Milliseconds (100 * ($Attempt + 1))
        }
        finally {
            if ($null -ne $Stream) {
                $Stream.Dispose()
                $Stream = $null
            }
        }
    }

    throw "JSONL_APPEND_FAILED: $Path : $($LastError.Exception.Message)"
}

# ============================================================
# VIDEO EXTENSIONS
# ============================================================

function Get-WorkerVideoExtensions {

    return @(
        ".mp4"
        ".mkv"
        ".mov"
        ".avi"
        ".webm"
        ".flv"
        ".wmv"

        ".3gp"
        ".3gpp"
        ".3g2"

        ".m4v"

        ".ts"
        ".mts"
        ".m2ts"
        ".m2v"

        ".mpeg"
        ".mpg"

        ".vob"
        ".ogv"

        ".drc"

        ".f4v"

        ".rm"
        ".rmvb"

        ".asf"
        ".divx"
        ".mxf"
        ".nut"

        ".dv"
        ".dif"

        ".h264"
        ".h265"
        ".hevc"

        ".vp9"
        ".av1"

        ".yuv"
        ".roq"
    )
}

# ============================================================
# VIDEO FILE TEST
# ============================================================

function Test-IsVideoFile {

    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        return $false
    }

    $Name = Split-Path `
        -Leaf `
        $Path

    if ($Name -match '(?i)\.d\.ts$') {
        return $false
    }

    if ($Name -match '(?i)\.recordid$') {
        return $false
    }

    if ($Name -match '(?i)\.json$') {
        return $false
    }

    if ($Name -match '(?i)\.txt$') {
        return $false
    }

    if ($Name -match '(?i)\.csv$') {
        return $false
    }

    if ($Name -match '(?i)\.xml$') {
        return $false
    }

    $Extension = [System.IO.Path]::GetExtension(
        $Path
    )

    if ([string]::IsNullOrWhiteSpace($Extension)) {
        return $false
    }

    $Extension = $Extension.ToLowerInvariant()

    $VideoExtensions = Get-WorkerVideoExtensions

    return (
        $VideoExtensions -contains $Extension
    )
}

# ============================================================
# CURRENT RUNTIME
# ============================================================

function Set-CurrentWorkerRuntime {

    param(
        [Parameter(Mandatory)]
        [object]$Runtime
    )

    $Runtime.ExecutionState = "RUNNING"

    $script:CurrentWorkerRuntime = $Runtime

    return $Runtime
}

# ============================================================
# RUNTIME LOADED MARKER
# ============================================================

$script:WorkerRuntimeLoaded = $true
'@

    $videouploadadapters = @'
# KAYA / ELMIDOR NEXUS — Video upload adapters
# PowerShell 5.1 compatible.
# Secrets are read from environment variables; never hard-code credentials here.
#
# YouTube environment variables:
#   KAYA_YOUTUBE_CLIENT_ID
#   KAYA_YOUTUBE_CLIENT_SECRET
#   KAYA_YOUTUBE_REFRESH_TOKEN
#
# Facebook Page credentials:
#   %LOCALAPPDATA%\KAYA\credentials\facebook_credentials.json
#   Fields: page_id, page_access_token, graph_api_version
#
# Safety defaults: YouTube uploads are PRIVATE; Facebook uploads are UNPUBLISHED.
# This module never moves files, mutates the ledger, or marks a job complete.
# A returned platform ID confirms API acceptance/creation, not independent public
# visibility. The orchestration layer owns persistence, reconciliation, and finalization.
# Never retry an uncertain upload before reconciling it against the platform.

Set-StrictMode -Version 1.0
$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Net.Http -ErrorAction Stop

function Get-KayaUploadEnv {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Name
    )

    $value = [Environment]::GetEnvironmentVariable($Name)

    if ([string]::IsNullOrWhiteSpace($value)) {
        throw "MISSING_REQUIRED_ENVIRONMENT_VARIABLE: $Name"
    }

    return $value
}


function Get-KayaUploadMimeType {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    switch ([IO.Path]::GetExtension($Path).ToLowerInvariant()) {
        ".mp4"  { "video/mp4"; break }
        ".mov"  { "video/quicktime"; break }
        ".m4v"  { "video/x-m4v"; break }
        ".avi"  { "video/x-msvideo"; break }
        ".mkv"  { "video/x-matroska"; break }
        ".webm" { "video/webm"; break }
        default { "application/octet-stream" }
    }
}


function Get-KayaHttpErrorDetail {
    param(
        [Parameter(Mandatory = $true)]
        [System.Management.Automation.ErrorRecord]$ErrorRecord
    )

    $exception = $ErrorRecord.Exception
    $statusCode = $null
    $responseBody = $null
    $response = $null

    # PowerShell may expose the HTTP response through WebException.
    if ($exception -is [System.Net.WebException]) {
        $response = $exception.Response
    }

    if ($null -ne $response) {

        try {

            if ($response -is [System.Net.HttpWebResponse]) {
                $statusCode = [int]$response.StatusCode
            }

            $stream = $response.GetResponseStream()

            if ($null -ne $stream) {

                $reader = New-Object System.IO.StreamReader($stream)

                try {
                    $responseBody = $reader.ReadToEnd()
                }
                finally {
                    $reader.Dispose()
                }
            }
        }
        catch {
            $responseBody = "HTTP_RESPONSE_READ_FAILED"
        }
    }

    if ([string]::IsNullOrWhiteSpace($responseBody)) {
        $responseBody = [string]$ErrorRecord.ErrorDetails.Message
    }

    if ([string]::IsNullOrWhiteSpace($responseBody)) {
        $responseBody = $exception.Message
    }

    # --------------------------------------------------------
    # Credential redaction
    # --------------------------------------------------------

    $responseBody = $responseBody -replace `
        '(?i)"access_token"\s*:\s*"[^"]+"',
        '"access_token":"[REDACTED]"'

    $responseBody = $responseBody -replace `
        '(?i)"refresh_token"\s*:\s*"[^"]+"',
        '"refresh_token":"[REDACTED]"'

    $responseBody = $responseBody -replace `
        '(?i)"client_secret"\s*:\s*"[^"]+"',
        '"client_secret":"[REDACTED]"'

    if ($responseBody.Length -gt 2000) {
        $responseBody = $responseBody.Substring(0, 2000)
    }

    return [PSCustomObject]@{
        exception_type = $exception.GetType().Name
        http_status    = $statusCode
        response       = $responseBody
    }
}


function Get-KayaYouTubeAccessToken {

    # ========================================================
    # PERSONAL OS YOUTUBE CREDENTIALS
    # ========================================================

    $credentialsPath = "C:\KAYA\ENTITY\PROFILE\PERSONAL-OS\SYSTEM\permissions\youtube_credentials.json"

    # --------------------------------------------------------
    # 1. Validate credentials file
    # --------------------------------------------------------

    if (!(Test-Path -LiteralPath $credentialsPath -PathType Leaf)) {
        throw "YOUTUBE_OAUTH_CREDENTIALS_FILE_NOT_FOUND: $credentialsPath"
    }

    # --------------------------------------------------------
    # 2. Read credentials JSON
    # --------------------------------------------------------

    try {

        $credentials = Get-Content `
            -LiteralPath $credentialsPath `
            -Raw `
            -Encoding UTF8 |
            ConvertFrom-Json
    }
    catch {

        throw "YOUTUBE_OAUTH_CREDENTIALS_JSON_INVALID"
    }

    # --------------------------------------------------------
    # 3. Validate provider
    # --------------------------------------------------------

    $provider = [string]$credentials.provider

    if ($provider -ne "google_youtube") {
        throw "YOUTUBE_CREDENTIAL_PROVIDER_INVALID: $provider"
    }

    # --------------------------------------------------------
    # 4. Read OAuth client configuration
    # --------------------------------------------------------

    $clientId = [string]$credentials.client_id
    $clientSecret = [string]$credentials.client_secret
    $tokenUri = [string]$credentials.token_uri

    if ([string]::IsNullOrWhiteSpace($clientId)) {
        throw "YOUTUBE_CLIENT_ID_MISSING_IN_JSON"
    }

    if ([string]::IsNullOrWhiteSpace($clientSecret)) {
        throw "YOUTUBE_CLIENT_SECRET_MISSING_IN_JSON"
    }

    if ([string]::IsNullOrWhiteSpace($tokenUri)) {
        $tokenUri = "https://oauth2.googleapis.com/token"
    }

    # --------------------------------------------------------
    # 5. Resolve refresh token
    #
    # Priority:
    #   1. Windows User Environment
    #   2. Personal OS credentials JSON
    # --------------------------------------------------------

    $refreshToken = [Environment]::GetEnvironmentVariable(
        "KAYA_YOUTUBE_REFRESH_TOKEN",
        "User"
    )

    if ([string]::IsNullOrWhiteSpace($refreshToken)) {
        $refreshToken = [string]$credentials.refresh_token
    }

    # --------------------------------------------------------
    # 6. Validate refresh token
    # --------------------------------------------------------

    if ([string]::IsNullOrWhiteSpace($refreshToken)) {

        throw (
            "YOUTUBE_REFRESH_TOKEN_MISSING: " +
            "KAYA_YOUTUBE_REFRESH_TOKEN is not configured " +
            "and credentials.refresh_token is empty."
        )
    }

    # --------------------------------------------------------
    # 7. Keep environment synchronized
    #
    # If token existed only in JSON, register it as a
    # Windows User environment variable for future workers.
    # --------------------------------------------------------

    $currentEnvToken = [Environment]::GetEnvironmentVariable(
        "KAYA_YOUTUBE_REFRESH_TOKEN",
        "User"
    )

    if ([string]::IsNullOrWhiteSpace($currentEnvToken)) {

        [Environment]::SetEnvironmentVariable(
            "KAYA_YOUTUBE_REFRESH_TOKEN",
            $refreshToken,
            "User"
        )

        $env:KAYA_YOUTUBE_REFRESH_TOKEN = $refreshToken
    }

    # --------------------------------------------------------
    # 8. Build token request
    # --------------------------------------------------------

    $body = @{
        client_id     = $clientId
        client_secret = $clientSecret
        refresh_token = $refreshToken
        grant_type    = "refresh_token"
    }

    # --------------------------------------------------------
    # 9. Request access token from Google
    # --------------------------------------------------------

    try {

        $response = Invoke-RestMethod `
            -Method Post `
            -Uri $tokenUri `
            -ContentType "application/x-www-form-urlencoded" `
            -Body $body `
            -TimeoutSec 60
    }
    catch {

        $detail = Get-KayaHttpErrorDetail `
            -ErrorRecord $_

        $status = if ($null -ne $detail.http_status) {
            $detail.http_status
        }
        else {
            "UNKNOWN"
        }

        throw (
            "YOUTUBE_OAUTH_TOKEN_REQUEST_FAILED: " +
            "HTTP=$status; " +
            "Exception=$($detail.exception_type); " +
            "GoogleResponse=$($detail.response)"
        )
    }

    # --------------------------------------------------------
    # 10. Validate access token
    # --------------------------------------------------------

    if (
        [string]::IsNullOrWhiteSpace(
            [string]$response.access_token
        )
    ) {
        throw "YOUTUBE_ACCESS_TOKEN_NOT_RETURNED"
    }

    # --------------------------------------------------------
    # 11. Return access token
    # --------------------------------------------------------

    return [string]$response.access_token
}

function Invoke-KayaYouTubeUpload {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory=$true)][string]$VideoPath,
        [Parameter(Mandatory=$true)][object]$Metadata,
        [ValidateSet("private","unlisted","public")][string]$PrivacyStatus = "private",
        [string]$CategoryId = "22",
        [string[]]$Tags = @()
    )

    if (!(Test-Path -LiteralPath $VideoPath -PathType Leaf)) {
        throw "YOUTUBE_VIDEO_NOT_FOUND"
    }
    if ([string]::IsNullOrWhiteSpace([string]$Metadata.title)) {
        throw "YOUTUBE_METADATA_TITLE_MISSING"
    }
    if ([string]::IsNullOrWhiteSpace([string]$Metadata.description)) {
        throw "YOUTUBE_METADATA_DESCRIPTION_MISSING"
    }

    $fileInfo = Get-Item -LiteralPath $VideoPath
    $accessToken = Get-KayaYouTubeAccessToken
    $mimeType = Get-KayaUploadMimeType -Path $VideoPath

    $snippet = @{
        title       = [string]$Metadata.title
        description = [string]$Metadata.description
        categoryId  = $CategoryId
    }
    if ($Tags.Count -gt 0) { $snippet.tags = @($Tags) }
    if (![string]::IsNullOrWhiteSpace([string]$Metadata.defaultLanguage)) {
        $snippet.defaultLanguage = [string]$Metadata.defaultLanguage
    }

    $requestBody = @{
        snippet = $snippet
        status  = @{ privacyStatus = $PrivacyStatus }
    } | ConvertTo-Json -Depth 20

    try {
        $init = Invoke-WebRequest `
            -UseBasicParsing `
            -Method Post `
            -Uri "https://www.googleapis.com/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status" `
            -Headers @{
                Authorization = "Bearer $accessToken"
                "X-Upload-Content-Length" = [string]$fileInfo.Length
                "X-Upload-Content-Type" = $mimeType
            } `
            -ContentType "application/json; charset=UTF-8" `
            -Body $requestBody `
            -TimeoutSec 120
    }
    catch {
    $detail = Get-KayaHttpErrorDetail -ErrorRecord $_

    $status = if ($null -ne $detail.http_status) {
        $detail.http_status
    }
    else {
        "UNKNOWN"
    }

    throw (
        "YOUTUBE_UPLOAD_SESSION_CREATE_FAILED: " +
        "HTTP=$status; " +
        "Exception=$($detail.exception_type); " +
        "GoogleResponse=$($detail.response)"
    )
}

    $uploadUri = [string]$init.Headers["Location"]
    if ([string]::IsNullOrWhiteSpace($uploadUri)) {
        throw "YOUTUBE_RESUMABLE_UPLOAD_URI_MISSING"
    }

    # Upload in resumable chunks. If a request loses its response, query
    # the session first and continue from Google's confirmed byte range.
    Add-Type -AssemblyName System.Net.Http
    $client = [System.Net.Http.HttpClient]::new()
    $client.Timeout = [TimeSpan]::FromHours(2)
    $fileStream = $null
    $payload = $null
    $chunkSize = 8MB
    $offset = [int64]0
    $noProgressRetries = 0
    $completedHttpStatus = 0

    try {
        $fileStream = [System.IO.File]::OpenRead($VideoPath)

        while ($offset -lt [int64]$fileInfo.Length) {
            $remaining = [int64]$fileInfo.Length - $offset
            $count = [int][Math]::Min([int64]$chunkSize, $remaining)
            $chunk = New-Object byte[] $count

            [void]$fileStream.Seek($offset, [System.IO.SeekOrigin]::Begin)
            $readTotal = 0
            while ($readTotal -lt $count) {
                $read = $fileStream.Read($chunk, $readTotal, $count - $readTotal)
                if ($read -le 0) {
                    throw "YOUTUBE_SOURCE_READ_INCOMPLETE: offset=$offset expected=$count actual=$readTotal"
                }
                $readTotal += $read
            }

            $request = [System.Net.Http.HttpRequestMessage]::new(
                [System.Net.Http.HttpMethod]::Put,
                $uploadUri
            )
            $request.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new(
                "Bearer",
                $accessToken
            )
            $request.Content = [System.Net.Http.ByteArrayContent]::new($chunk)
            $request.Content.Headers.ContentType = [Net.Http.Headers.MediaTypeHeaderValue]::Parse($mimeType)
            $request.Content.Headers.ContentRange = [System.Net.Http.Headers.ContentRangeHeaderValue]::new(
                [int64]$offset,
                [int64]($offset + $count - 1),
                [int64]$fileInfo.Length
            )

            $response = $null
            $transportError = $null
            try {
                $response = $client.SendAsync($request).GetAwaiter().GetResult()
            }
            catch {
                $transportError = $_.Exception.Message
            }
            finally {
                $request.Dispose()
            }

            if ($null -eq $response) {
                # Never guess how many bytes Google received. Ask the upload
                # session and resume from the server-confirmed Range header.
                $statusRequest = [System.Net.Http.HttpRequestMessage]::new(
                    [System.Net.Http.HttpMethod]::Put,
                    $uploadUri
                )
                $statusRequest.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new(
                    "Bearer",
                    $accessToken
                )
                $statusRequest.Content = [System.Net.Http.ByteArrayContent]::new([byte[]]@())
                $statusRequest.Content.Headers.ContentRange = [System.Net.Http.Headers.ContentRangeHeaderValue]::new(
                    [int64]$fileInfo.Length
                )

                try {
                    $statusResponse = $client.SendAsync($statusRequest).GetAwaiter().GetResult()
                }
                catch {
                    throw (
                        "YOUTUBE_UPLOAD_RESULT_UNCERTAIN: " +
                        "transport_error=$transportError; status_check_error=$($_.Exception.Message); " +
                        "last_confirmed_byte=$($offset - 1). Reconcile before retrying."
                    )
                }
                finally {
                    $statusRequest.Dispose()
                }

                if ([int]$statusResponse.StatusCode -in @(200, 201)) {
                    $statusText = $statusResponse.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                    $payload = $statusText | ConvertFrom-Json -ErrorAction Stop
                    $completedHttpStatus = [int]$statusResponse.StatusCode
                    $statusResponse.Dispose()
                    break
                }

                if ([int]$statusResponse.StatusCode -ne 308) {
                    $statusText = $statusResponse.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                    throw "YOUTUBE_UPLOAD_STATUS_CHECK_HTTP_$([int]$statusResponse.StatusCode): $statusText"
                }

                $rangeText = ""
                try { $rangeText = [string]$statusResponse.Headers.GetValues("Range")[0] } catch { }
                $confirmedOffset = [int64]0
                if ($rangeText -match '(\d+)-(\d+)$') {
                    $confirmedOffset = [int64]$Matches[2] + 1
                }

                if ($confirmedOffset -le $offset) {
                    $noProgressRetries++
                    if ($noProgressRetries -gt 3) {
                        throw (
                            "YOUTUBE_UPLOAD_RESULT_UNCERTAIN: Google confirmed no forward progress " +
                            "after repeated status checks; confirmed_bytes=$confirmedOffset."
                        )
                    }
                }
                else {
                    $noProgressRetries = 0
                }

                $offset = $confirmedOffset
                $statusResponse.Dispose()
                continue
            }

            $httpStatus = [int]$response.StatusCode
            if ($httpStatus -in @(200, 201)) {
                $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                $payload = $responseText | ConvertFrom-Json -ErrorAction Stop
                $completedHttpStatus = $httpStatus
                $response.Dispose()
                break
            }

            if ($httpStatus -eq 308) {
                $rangeText = ""
                try { $rangeText = [string]$response.Headers.GetValues("Range")[0] } catch { }
                $confirmedOffset = [int64]0
                if ($rangeText -match '(\d+)-(\d+)$') {
                    $confirmedOffset = [int64]$Matches[2] + 1
                }

                if ($confirmedOffset -le $offset) {
                    $noProgressRetries++
                    if ($noProgressRetries -gt 3) {
                        throw "YOUTUBE_UPLOAD_NO_PROGRESS: confirmed_bytes=$confirmedOffset."
                    }
                }
                else {
                    $noProgressRetries = 0
                }

                $offset = $confirmedOffset
                $response.Dispose()
                continue
            }

            $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            $response.Dispose()
            if ($httpStatus -ge 500) {
                throw (
                    "YOUTUBE_UPLOAD_RESULT_UNCERTAIN: HTTP=$httpStatus; " +
                    "GoogleResponse=$responseText. Check the resumable session before retrying."
                )
            }

            throw ("YOUTUBE_UPLOAD_HTTP_{0}: GoogleResponse={1}" -f $httpStatus, $response)
        }

        if ($null -eq $payload) {
            # If the last response was 308 at the total byte count, verify
            # completion explicitly instead of assuming the video was created.
            $statusRequest = [System.Net.Http.HttpRequestMessage]::new(
                [System.Net.Http.HttpMethod]::Put,
                $uploadUri
            )
            $statusRequest.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new(
                "Bearer",
                $accessToken
            )
            $statusRequest.Content = [System.Net.Http.ByteArrayContent]::new([byte[]]@())
            $statusRequest.Content.Headers.ContentRange = [System.Net.Http.Headers.ContentRangeHeaderValue]::new(
                [int64]$fileInfo.Length
            )
            try {
                $statusResponse = $client.SendAsync($statusRequest).GetAwaiter().GetResult()
                if ([int]$statusResponse.StatusCode -in @(200, 201)) {
                    $statusText = $statusResponse.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                    $payload = $statusText | ConvertFrom-Json -ErrorAction Stop
                    $completedHttpStatus = [int]$statusResponse.StatusCode
                }
                else {
                    throw "YOUTUBE_UPLOAD_COMPLETION_NOT_CONFIRMED: HTTP=$([int]$statusResponse.StatusCode)"
                }
                $statusResponse.Dispose()
            }
            finally {
                $statusRequest.Dispose()
            }
        }
    }
    catch {
        $detailMessage = $_.Exception.Message
        if ($detailMessage -match '(?i)^YOUTUBE_UPLOAD_(HTTP|STATUS_CHECK_HTTP|COMPLETION_NOT_CONFIRMED|SOURCE_READ_INCOMPLETE|NO_PROGRESS|RESULT_UNCERTAIN)') {
            throw $detailMessage
        }
        throw "YOUTUBE_UPLOAD_RESULT_UNCERTAIN: $detailMessage. Reconcile before retrying."
    }
    finally {
        if ($null -ne $fileStream) { $fileStream.Dispose() }
        if ($null -ne $client) { $client.Dispose() }
    }

    if ([string]::IsNullOrWhiteSpace([string]$payload.id)) {
        throw "YOUTUBE_UPLOAD_RESPONSE_MISSING_VIDEO_ID"
    }

    return [PSCustomObject]@{
        platform       = "youtube"
        upload_state   = "uploaded_private_or_requested_visibility"
        platform_id    = [string]$payload.id
        platform_url   = "https://www.youtube.com/watch?v=$([string]$payload.id)"
        privacy_status = $PrivacyStatus
        http_status    = $completedHttpStatus
        upload_method  = "resumable_chunked_with_status_reconciliation"
        chunk_size_bytes = $chunkSize
        uploaded_at    = [DateTime]::UtcNow.ToString("o")
    }
}


function Get-KayaFacebookCredentials {

    $credentialsPath = "C:\KAYA\ENTITY\PROFILE\PERSONAL-OS\SYSTEM\permissions\facebook_credentials.json"

    if (!(Test-Path -LiteralPath $credentialsPath -PathType Leaf)) {
        throw "FACEBOOK_CREDENTIALS_FILE_NOT_FOUND: $credentialsPath"
    }

    try {
        $credentials = Get-Content `
            -LiteralPath $credentialsPath `
            -Raw `
            -Encoding UTF8 |
            ConvertFrom-Json
    }
    catch {
        throw "FACEBOOK_CREDENTIALS_JSON_INVALID"
    }

    $provider = [string]$credentials.provider

    if ($provider -ne "facebook") {
        throw "FACEBOOK_CREDENTIAL_PROVIDER_INVALID: $provider"
    }

    $pageId = [string]$credentials.page_id
    $pageToken = [string]$credentials.page_access_token
    $apiVersion = [string]$credentials.graph_api_version

    if (
        [string]::IsNullOrWhiteSpace($pageId) -or
        $pageId -match '^REPLACE_'
    ) {
        throw "FACEBOOK_PAGE_ID_NOT_CONFIGURED"
    }

    if (
        [string]::IsNullOrWhiteSpace($pageToken) -or
        $pageToken -match '^REPLACE_'
    ) {
        throw "FACEBOOK_PAGE_ACCESS_TOKEN_NOT_CONFIGURED"
    }

    if (
        [string]::IsNullOrWhiteSpace($apiVersion) -or
        $apiVersion -notmatch '^v\d+\.\d+$'
    ) {
        throw "FACEBOOK_GRAPH_API_VERSION_INVALID"
    }

    return [PSCustomObject]@{
        PageId          = $pageId
        PageAccessToken = $pageToken
        GraphApiVersion = $apiVersion
        CredentialsPath = $credentialsPath
    }
}

function Invoke-KayaFacebookMultipartPhase {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory=$true)][System.Net.Http.HttpClient]$Client,
        [Parameter(Mandatory=$true)][string]$Uri,
        [Parameter(Mandatory=$true)][hashtable]$Fields,
        [string]$FilePath,
        [byte[]]$ChunkBytes,
        [string]$FileFieldName = "video_file_chunk",
        [string]$Phase = "unknown"
    )

    $multipart = [System.Net.Http.MultipartFormDataContent]::new()
    $chunkContent = $null

    try {
        foreach ($key in $Fields.Keys) {
            $value = [string]$Fields[$key]
            $multipart.Add(
                [System.Net.Http.StringContent]::new($value),
                [string]$key
            )
        }

        if ($null -ne $ChunkBytes) {
            $chunkContent = [System.Net.Http.ByteArrayContent]::new($ChunkBytes)
            $chunkContent.Headers.ContentType = [Net.Http.Headers.MediaTypeHeaderValue]::Parse("application/octet-stream")
            $multipart.Add(
                $chunkContent,
                $FileFieldName,
                [System.IO.Path]::GetFileName($FilePath)
            )
        }

        try {
            $response = $Client.PostAsync($Uri, $multipart).GetAwaiter().GetResult()
            $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        }
        catch {
            throw (
                "FACEBOOK_UPLOAD_TRANSPORT_UNCERTAIN: phase=$Phase; " +
                "exception=$($_.Exception.GetType().Name); detail=$($_.Exception.Message)"
            )
        }

        if (!$response.IsSuccessStatusCode) {
            $safeBody = [string]$responseText
            $safeBody = $safeBody -replace '(?i)"access_token"\s*:\s*"[^"]+"', '"access_token":"[REDACTED]"'
            $safeBody = $safeBody -replace '(?i)access_token\s*[=:]\s*[^\s,;"]+', 'access_token=[REDACTED]'
            $safeBody = $safeBody -replace '[\r\n]+', ' '
            if ($safeBody.Length -gt 1200) {
                $safeBody = $safeBody.Substring(0, 1200)
            }

            $reason = [string]$response.ReasonPhrase
            if ([int]$response.StatusCode -ge 500 -and
                $Phase -in @("transfer", "finish")) {
                throw (
                    "FACEBOOK_UPLOAD_RESULT_UNCERTAIN: phase=$Phase; " +
                    "HTTP=$([int]$response.StatusCode); reason=$reason; response=$safeBody. " +
                    "Reconcile the Facebook upload session before retrying."
                )
            }

            throw (
                "FACEBOOK_UPLOAD_HTTP_$([int]$response.StatusCode): " +
                "phase=$Phase; reason=$reason; response=$safeBody"
            )
        }

        try {
            $payload = $responseText | ConvertFrom-Json -ErrorAction Stop
        }
        catch {
            throw "FACEBOOK_UPLOAD_RESPONSE_INVALID: phase=$Phase; HTTP=$([int]$response.StatusCode); response=$responseText"
        }

        return $payload
    }
    finally {
        if ($null -ne $chunkContent) { $chunkContent.Dispose() }
        if ($null -ne $multipart) { $multipart.Dispose() }
    }
}


function Invoke-KayaFacebookPageVideoUpload {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory=$true)][string]$VideoPath,
        [Parameter(Mandatory=$true)][object]$Metadata,
        [bool]$Published = $false,
        [string]$ApiVersion
    )

    if (!(Test-Path -LiteralPath $VideoPath -PathType Leaf)) {
        throw "FACEBOOK_VIDEO_NOT_FOUND"
    }

    $fileInfo = Get-Item -LiteralPath $VideoPath
    if ($fileInfo.Length -le 0) {
        throw "FACEBOOK_VIDEO_EMPTY"
    }

    $facebookTitle = [string]$Metadata.title
    if ([string]::IsNullOrWhiteSpace($facebookTitle)) {
        $facebookTitle = [string]$Metadata.subject
    }
    if ([string]::IsNullOrWhiteSpace($facebookTitle)) {
        $facebookTitle = [string]$fileInfo.BaseName
    }

    $facebookDescription = [string]$Metadata.description
    if ([string]::IsNullOrWhiteSpace($facebookDescription)) {
        $facebookDescription = [string]$Metadata.message
    }

    $facebookHashtags = @()
    if ($null -ne $Metadata.hashtags) {
        $facebookHashtags = @($Metadata.hashtags | Where-Object {
            ![string]::IsNullOrWhiteSpace([string]$_)
        })
    }
    if ($facebookHashtags.Count -gt 0) {
        $tagText = ($facebookHashtags | ForEach-Object {
            $tag = ([string]$_).Trim()
            if ($tag.StartsWith('#')) { $tag } else { "#$tag" }
        }) -join ' '
        if ([string]::IsNullOrWhiteSpace($facebookDescription)) {
            $facebookDescription = $tagText
        }
        elseif ($facebookDescription -notmatch [regex]::Escape(([string]$facebookHashtags[0]).TrimStart('#'))) {
            $facebookDescription = ($facebookDescription.Trim() + "`r`n`r`n" + $tagText).Trim()
        }
    }

    $facebookCredentials = Get-KayaFacebookCredentials
    $pageId = [string]$facebookCredentials.PageId
    $pageToken = [string]$facebookCredentials.PageAccessToken

    if ([string]::IsNullOrWhiteSpace($ApiVersion)) {
        $ApiVersion = [string]$facebookCredentials.GraphApiVersion
    }
    if ($ApiVersion -notmatch '^v\d+\.\d+$') {
        throw "FACEBOOK_GRAPH_API_VERSION_INVALID"
    }

    Add-Type -AssemblyName System.Net.Http
    $client = [System.Net.Http.HttpClient]::new()
    $client.Timeout = [TimeSpan]::FromHours(2)
    $uri = "https://graph-video.facebook.com/$ApiVersion/$pageId/videos"
    $fileStream = $null
    $uploadSessionId = ""
    $videoId = ""

    try {
        # Large Page videos use Meta's start / transfer / finish upload phases.
        $startFields = @{
            upload_phase = "start"
            file_size = [string]$fileInfo.Length
            access_token = $pageToken
            title = $facebookTitle
        }

        $session = Invoke-KayaFacebookMultipartPhase `
            -Client $client `
            -Uri $uri `
            -Fields $startFields `
            -Phase "start"

        $uploadSessionId = [string]$session.upload_session_id
        $videoId = [string]$session.video_id
        if ([string]::IsNullOrWhiteSpace($videoId)) {
            $videoId = [string]$session.id
        }
        if ([string]::IsNullOrWhiteSpace($uploadSessionId)) {
            throw "FACEBOOK_UPLOAD_SESSION_ID_MISSING: start phase did not return upload_session_id."
        }

        if (![bool]$session.skip_upload) {
            $fileStream = [System.IO.File]::OpenRead($VideoPath)
            $startOffset = [int64]$session.start_offset
            $endOffset = [int64]$session.end_offset
            $transferCount = 0

            while ($startOffset -lt [int64]$fileInfo.Length) {
                $transferCount++
                if ($transferCount -gt 10000) {
                    throw "FACEBOOK_UPLOAD_CHUNK_LIMIT_EXCEEDED"
                }
                if ($endOffset -le $startOffset -or $endOffset -gt [int64]$fileInfo.Length) {
                    throw "FACEBOOK_UPLOAD_INVALID_SERVER_OFFSETS: start=$startOffset end=$endOffset total=$($fileInfo.Length)"
                }

                $bytesToRead = [int]($endOffset - $startOffset)
                $chunk = New-Object byte[] $bytesToRead
                [void]$fileStream.Seek($startOffset, [System.IO.SeekOrigin]::Begin)

                $readTotal = 0
                while ($readTotal -lt $bytesToRead) {
                    $read = $fileStream.Read($chunk, $readTotal, $bytesToRead - $readTotal)
                    if ($read -le 0) {
                        throw "FACEBOOK_UPLOAD_SOURCE_READ_INCOMPLETE: offset=$startOffset expected=$bytesToRead actual=$readTotal"
                    }
                    $readTotal += $read
                }

                $transferFields = @{
                    upload_phase = "transfer"
                    upload_session_id = $uploadSessionId
                    start_offset = [string]$startOffset
                    access_token = $pageToken
                }

                $transfer = Invoke-KayaFacebookMultipartPhase `
                    -Client $client `
                    -Uri $uri `
                    -Fields $transferFields `
                    -FilePath $VideoPath `
                    -ChunkBytes $chunk `
                    -Phase "transfer"

                $nextStart = [int64]$transfer.start_offset
                $nextEnd = [int64]$transfer.end_offset
                if ($nextStart -le $startOffset -and $nextStart -lt [int64]$fileInfo.Length) {
                    throw "FACEBOOK_UPLOAD_OFFSET_DID_NOT_ADVANCE: previous=$startOffset next=$nextStart"
                }

                $startOffset = $nextStart
                $endOffset = $nextEnd
            }
        }

        $finishFields = @{
            upload_phase = "finish"
            upload_session_id = $uploadSessionId
            access_token = $pageToken
            published = $Published.ToString().ToLowerInvariant()
        }
        if (![string]::IsNullOrWhiteSpace($facebookTitle)) {
            $finishFields.title = $facebookTitle
        }
        if (![string]::IsNullOrWhiteSpace($facebookDescription)) {
            $finishFields.description = $facebookDescription
        }

        $finished = Invoke-KayaFacebookMultipartPhase `
            -Client $client `
            -Uri $uri `
            -Fields $finishFields `
            -Phase "finish"

        $confirmedVideoId = [string]$finished.id
        if ([string]::IsNullOrWhiteSpace($confirmedVideoId)) {
            $confirmedVideoId = [string]$finished.video_id
        }
        if ([string]::IsNullOrWhiteSpace($confirmedVideoId)) {
            $confirmedVideoId = $videoId
        }
        if ([string]::IsNullOrWhiteSpace($confirmedVideoId)) {
            throw "FACEBOOK_UPLOAD_RESPONSE_MISSING_VIDEO_ID: finish response did not include a video ID."
        }

        return [PSCustomObject]@{
            schema_version = "1.2"
            platform = "facebook"
            upload_state = if ($Published) { "publish_requested_id_confirmed" } else { "upload_unpublished_id_confirmed" }
            platform_id = $confirmedVideoId
            platform_url = "https://www.facebook.com/watch/?v=$confirmedVideoId"
            published = $Published
            upload_session_id = $uploadSessionId
            upload_method = "resumable_chunked"
            upload_protocol = "Meta Graph API start-transfer-finish"
            http_status = 200
            uploaded_at = [DateTime]::UtcNow.ToString("o")
        }
    }
    catch {
        $message = $_.Exception.Message
        if ($message -match '(?i)FACEBOOK_UPLOAD_TRANSPORT_UNCERTAIN|FACEBOOK_UPLOAD_RESPONSE_INVALID') {
            throw "FACEBOOK_UPLOAD_RESULT_UNCERTAIN: session=$uploadSessionId; $message. Reconcile before retrying."
        }
        throw
    }
    finally {
        if ($null -ne $fileStream) { $fileStream.Dispose() }
        if ($null -ne $client) { $client.Dispose() }
    }
}

function Invoke-KayaPlatformUpload {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory=$true)]
        [ValidateSet("youtube","facebook")]
        [string]$Platform,
        [Parameter(Mandatory=$true)][string]$VideoPath,
        [Parameter(Mandatory=$true)][object]$Metadata,
        [ValidateSet("private","unlisted","public")][string]$YouTubePrivacyStatus = "private",
        [bool]$FacebookPublished = $false,
        [string]$FacebookApiVersion
    )

    if (!(Test-Path -LiteralPath $VideoPath -PathType Leaf)) {
        throw "UPLOAD_VIDEO_NOT_FOUND"
    }
    if ($null -eq $Metadata) {
        throw "UPLOAD_METADATA_MISSING"
    }

    switch ($Platform.ToLowerInvariant()) {
        "youtube" {
            return (Invoke-KayaYouTubeUpload `
                -VideoPath $VideoPath `
                -Metadata $Metadata `
                -PrivacyStatus $YouTubePrivacyStatus)
        }
        "facebook" {
            return (Invoke-KayaFacebookPageVideoUpload `
                -VideoPath $VideoPath `
                -Metadata $Metadata `
                -Published $FacebookPublished `
                -ApiVersion $FacebookApiVersion)
        }
        default {
            throw "UPLOAD_PLATFORM_NOT_SUPPORTED"
        }
    }
}
'@

    $machineenvironment = @'
[CmdletBinding()]
param(
    [hashtable]$Context = @{}
)

$ErrorActionPreference = 'Stop'
throw 'MEDIA_WORKER_PLACEHOLDER: install the real worker implementation before execution.'
'@

    $MetadataConfig = @'
{
  "schemaVersion": "1.0",
  "version": "1.0.0",
  "defaults": {
    "titleTemplate": "KAYA Video {number} | Automatic Publishing",
    "description": "This video is processed and prepared for publication by the KAYA/NEXUS system. The system generates the publication metadata and manages the upload workflow with minimal manual intervention.",
    "tags": ["KAYA", "NEXUS", "Automation", "Automatic Publishing", "Digital Workflow"],
    "language": "en",
    "youtubePrivacyStatus": "unlisted",
    "youtubeCategoryId": "22"
  },
  "platforms": ["youtube", "facebook"],
  "paths": {
    "metadata": "DATA\\media\\metadata",
    "sequenceRegistry": "video_sequence_registry.csv"
  },
  "validation": { "maxTitleLength": 100 }
}

'@

    $MetadataSchema = @'
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "KAYA Default Video Metadata",
  "type": "object",
  "required": ["schemaVersion", "generator", "recordId", "fileName", "sha256", "platform", "title", "description", "tags", "language", "validation"],
  "properties": {
    "schemaVersion": { "const": "1.0" },
    "generator": { "const": "KAYA.DefaultMetadataEngine" },
    "recordId": { "type": "string", "minLength": 1 },
    "fileName": { "type": "string", "minLength": 1 },
    "sha256": { "type": "string", "pattern": "^[a-f0-9]{64}$" },
    "sequence": { "type": "integer", "minimum": 1 },
    "platform": { "enum": ["youtube", "facebook"] },
    "title": { "type": "string", "minLength": 1, "maxLength": 100 },
    "description": { "type": "string", "minLength": 1 },
    "tags": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
    "language": { "type": "string", "minLength": 2 },
    "generatedAtUtc": { "type": "string" },
    "validation": { "type": "object" }
  }
}

'@

    $DefaultProfile = @'

'@

    $PublishConfig = @'

'@

    $FacebookCredentials = @'

'@

    $YouTubeCredentials = @'

'@

    $Files = @(
        @{ Path = 'SERVICES\media\workers\analyzer.video.py'; Content = $analyzervideo },
        @{ Path = 'SERVICES\media\workers\video.analyzer.ps1'; Content = $videoanalyzer },
        @{ Path = 'SERVICES\media\workers\video.audit.ps1'; Content = $videoaudit },
        @{ Path = 'SERVICES\media\workers\video.compress.ps1'; Content = $videocompress },
        @{ Path = 'SERVICES\media\workers\video.discovery.ps1'; Content = $videodiscovery },
        @{ Path = 'SERVICES\media\workers\video.distribution.ps1'; Content = $videodistribution },
        @{ Path = 'SERVICES\media\workers\video.repair.ps1'; Content = $videorepair },
        @{ Path = 'SERVICES\media\workers\video.speed.ps1'; Content = $videospeed },
        @{ Path = 'TOOLS\media\publisher\video.upload.adapters.ps1'; Content = $videouploadadapters },

        @{ Path = 'TOOLS\media\publisher\metadata\metadata.config.json'; Content = $MetadataConfig },
        @{ Path = 'TOOLS\media\publisher\metadata\metadata.integration.ps1'; Content = $metadataintegration },
        @{ Path = 'TOOLS\media\publisher\metadata\metadata.schema.json'; Content = $MetadataSchema },
        @{ Path = 'TOOLS\media\publisher\metadata\metadata_engine.ps1'; Content = $metadataengines },
        @{ Path = 'TOOLS\media\publisher\metadata\metadata_engine.py'; Content = $metadataengine },
        @{ Path = 'TOOLS\media\publisher\metadata\metadata_generator.ps1'; Content = $metadatagenerator },
        @{ Path = 'TOOLS\media\publisher\metadata\video_inspector.py'; Content = $videoinspector },
        @{ Path = 'TOOLS\media\publisher\metadata\profiles\default.profile.json'; Content = $DefaultProfile },

        @{ Path = 'SYSTEM\configuration\publish.config.json'; Content = $PublishConfig },
        @{ Path = 'SYSTEM\constitution\worker.runtime.ps1'; Content = $workerruntime },
        @{ Path = 'SYSTEM\governance\machine.environment.ps1'; Content = $machineenvironment },
        @{ Path = 'SYSTEM\permissions\facebook_credentials.json'; Content = $FacebookCredentials },
        @{ Path = 'SYSTEM\permissions\youtube_credentials.json'; Content = $YouTubeCredentials }
    )

    foreach ($Entry in $Files) {
        $FullPath = Join-Path $PersonalOSRoot $Entry.Path
        if (Ensure-TextFile -Path $FullPath -Content $Entry.Content) {
            $Created.Add($Entry.Path)
        }
    }

    return [ordered]@{
        expected_files = $Files.Count
        created_files = $Created.Count
        created = @($Created.ToArray())
        root = $PersonalOSRoot
        existing_files_preserved = $true
        placeholders_are_executable_workers = $false
    }
}

# =====================================================================
# 7. CORE INITIALIZATION
# =====================================================================

function Initialize-Core {

    $IdentityPath = Join-Path $PersonalOSRoot 'SYSTEM\identity.json'

    $PersonalOSId = [guid]::NewGuid().ToString()

    if (Test-Path -LiteralPath $IdentityPath -PathType Leaf) {

        try {
            $ExistingIdentity = Get-Content `
                -LiteralPath $IdentityPath `
                -Raw `
                -Encoding UTF8 | ConvertFrom-Json

            if ($ExistingIdentity.personal_os_id) {
                $PersonalOSId = [string]$ExistingIdentity.personal_os_id
            }
        }
        catch {
            throw "IDENTITY_FILE_INVALID: $IdentityPath"
        }
    }

    $script:PersonalOSId = $PersonalOSId

    $Identity = [ordered]@{
        schema_version = '1.0.0'
        personal_os_id = $PersonalOSId
        entity_type = 'digital-human-environment'
        status = 'initialized'
        created_at = $StartedAt
    }

    $Manifest = [ordered]@{
        schema_version = '1.0.0'
        name = 'Personal OS'
        architecture_version = $ArchitectureVersion
        worker_version = $WorkerVersion
        parent_system = 'Elmidor Nexus'
        entity_root = $PersonalOSRoot

        domains = @(
            'SYSTEM'
            'DATA'
            'LIFE'
            'SERVICES'
            'LOGS'
            'CONNECTIONS'
            'TOOLS'
            'WORKSPACES'
            'STATE'
        )

        capabilities = @(
            'general'
            'identity'
            'accounts'
            'personal-organization'
            'knowledge-management'
            'activity-management'
        )

        created_at = $StartedAt
    }

    $Configuration = [ordered]@{
        schema_version = '1.0.0'
        language = $null
        timezone = $null
        date_format = 'yyyy-MM-dd'
        time_format = '24h'
        default_space = 'personal'
        automatic_archival = $false
        created_at = $StartedAt
    }

    $Permissions = [ordered]@{
        schema_version = '1.0.0'
        default_access = 'restricted'
        external_connections = $false
        account_access = $false
        credential_access = $false
        filesystem_access = 'personal-os-root'
        require_authorization_for_sensitive_actions = $true
    }

    $Policies = [ordered]@{
        schema_version = '1.0.0'
        preserve_existing_data = $true
        create_optional_resources_on_demand = $true
        prevent_duplicate_records = $true
        protect_credentials = $true
        require_authorization_for_external_actions = $true
    }

    Ensure-JsonFile `
        -Path $IdentityPath `
        -Data $Identity

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\manifest.json') `
        -Data $Manifest

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\configuration.json') `
        -Data $Configuration

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\permissions.json') `
        -Data $Permissions

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\policies.json') `
        -Data $Policies
}

# =====================================================================
# 8. LIFE INITIALIZATION
# =====================================================================

function Initialize-Life {

    $Profile = [ordered]@{
        schema_version = '2.0.0'
        profile_id = [guid]::NewGuid().ToString()
        display_name = $null
        description = $null
        profile_type = @(
            'general'
        )
        created_at = $StartedAt
    }

    $Preferences = [ordered]@{
        schema_version = '2.0.0'
        communication = @{}
        organization = @{}
        productivity = @{}
        accessibility = @{}
        updated_at = $StartedAt
    }

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'LIFE\profile.json') `
        -Data $Profile

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'LIFE\preferences.json') `
        -Data $Preferences

}

# =====================================================================
# 9. ACCOUNTS INITIALIZATION
# =====================================================================

function Initialize-Accounts {

    $AccountRecordTemplate = [ordered]@{
        account_id = $null
        account_type = $null
        category = $null
        provider = $null
        service = $null
        platform = $null

        display_name = $null
        username = $null
        email = $null
        profile_url = $null

        status = $null
        role = $null
        roles = @()

        identifiers = @{}
        tags = @()
        metadata = @{}

        connection_ref = $null
        credential_ref = $null

        notes = $null

        created_at = $null
        updated_at = $null
        last_verified_at = $null
    }

    $Registry = [ordered]@{
        schema_version = '2.0.0'
        registry_type = 'digital-account-registry'

        purpose = 'Generic registry for any digital account or identity.'
        secrets_policy = 'Store references only. Never store plaintext credentials or secrets.'

        accounts = @()
        total_accounts = 0

        supported_categories = @(
            'identity'
            'communication'
            'social'
            'work'
            'business'
            'finance'
            'shopping'
            'education'
            'cloud'
            'developer'
            'media'
            'gaming'
            'community'
            'productivity'
            'other'
        )

        record_template = $AccountRecordTemplate

        created_at = $StartedAt
        updated_at = $StartedAt
    }

    Ensure-JsonFile `
        -Path (
            Join-Path `
                $PersonalOSRoot `
                'CONNECTIONS\accounts\registry.json'
        ) `
        -Data $Registry
}

# =====================================================================
# 10. STATE INITIALIZATION
# =====================================================================

function Initialize-State {

    $BootstrapState = [ordered]@{
        schema_version = '1.0.0'
        personal_os_id = $PersonalOSId
        architecture_version = $ArchitectureVersion
        worker_version = $WorkerVersion
        bootstrap_status = 'completed'
        last_bootstrap_at = $StartedAt
        parent_runtime = 'Elmidor Nexus'
    }

    $StatePath = Join-Path `
        $PersonalOSRoot `
        'STATE\bootstrap.state.json'

    Ensure-JsonFile `
        -Path $StatePath `
        -Data $BootstrapState
}

# =====================================================================
# 11. MAIN EXECUTION
# =====================================================================

$ExitCode = 0

$Result = $null

try {

    Ensure-Directory -Path $LogRoot
    Ensure-Directory -Path $SignalRoot

    Write-WorkerLog 'INFO' "WORKER_START version=$WorkerVersion"
    Write-WorkerLog 'INFO' "KAYA_ROOT=$KayaRoot"
    Write-WorkerLog 'INFO' "PERSONAL_OS_ROOT=$PersonalOSRoot"

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 5 `
        -Note 'Loading Personal OS context.'

    Import-CommandContext

    if (!(Test-Path -LiteralPath $KayaRoot -PathType Container)) {
        throw "KAYA_ROOT_NOT_FOUND: $KayaRoot"
    }

    Ensure-Directory -Path $PersonalOSRoot

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 20 `
        -Note 'Initializing Personal OS domains.'

    Initialize-DirectoryStructure

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 35 `
        -Note 'Creating media worker and publisher placeholders.'

    $MediaPlaceholderResult = Initialize-MediaPlaceholders

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 45 `
        -Note 'Initializing Core architecture.'

    Initialize-Core

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 65 `
        -Note 'Initializing personal environment.'

    Initialize-Life

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 80 `
        -Note 'Initializing digital account registry.'

    Initialize-Accounts

    Initialize-State

    $Result = [ordered]@{
        command_id = $CommandId
        execution_id = $ExecutionId
        personal_os_id = $PersonalOSId
        personal_os_root = $PersonalOSRoot
        architecture_version = $ArchitectureVersion
        worker_version = $WorkerVersion
        status = 'completed'
        initialized_domains = @(
            'SYSTEM'
            'DATA'
            'LIFE'
            'SERVICES'
            'LOGS'
            'CONNECTIONS'
            'TOOLS'
            'WORKSPACES'
            'STATE'
        )
        account_registry = Join-Path `
            $PersonalOSRoot `
            'CONNECTIONS\accounts\registry.json'
        media_placeholders = $MediaPlaceholderResult
        log_path = $LogPath
    }

    Write-WorkerLog 'INFO' 'PERSONAL_OS_INITIALIZATION_COMPLETED'

    Write-WorkerSignal `
        -Status 'completed' `
        -Progress 100 `
        -Note 'Personal OS initialized successfully.' `
        -Result $Result

}
catch {

    $ExitCode = 1

    $ErrorMessage = $_.Exception.Message

    $Result = [ordered]@{
        command_id = $CommandId
        execution_id = $ExecutionId
        personal_os_id = $PersonalOSId
        personal_os_root = $PersonalOSRoot
        status = 'failed'
        error = $ErrorMessage
        log_path = $LogPath
    }

    try {

        Write-WorkerLog 'ERROR' $ErrorMessage

        Write-WorkerSignal `
            -Status 'failed' `
            -Progress 100 `
            -Note $ErrorMessage `
            -Result $Result

    }
    catch {
        Write-Error "WORKER_FAILURE_SIGNAL_ERROR: $($_.Exception.Message)"
    }
}

# =====================================================================
# 14. FINAL OUTPUT
# =====================================================================

if ($null -ne $Result) {

    $Result | ConvertTo-Json -Depth 20
}

exit $ExitCode

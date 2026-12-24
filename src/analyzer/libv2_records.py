"""The v2 library records as their writers write them — one implementation, in plain Python 3.11
with nothing but the standard library, of what a source record says about an original, what a
version record says about the cut it is, what a package record says the package carries and
lost, what an extra record says about bonus material, and the checksums and the .complete marker
that close a version's chain.

Two writers use it, and they must agree byte for byte, because the deletion gate — the essence of
a version's sources minus the essence of its package — is computed from what they write:

  * the packager, which records an original the first time it packages it (sources/<sourceId>/),
    and every package it makes (versions/<versionId>/, extras/<extraId>/). It vendors this file
    byte-identically, and a hash test in each repository guards the copy;
  * library-v2-from-catalog.py, which records what a catalog already holds, and imports it.

Nothing here reads a database, the network or a clock: every moment is passed in, every id is
derived (did) or given, and the same inputs always make the same bytes. Nothing here writes a file
either — the builders return records and bytes, and the writer puts them where its layout says,
through a temporary file and a rename. What a builder could not know stays empty rather than
guessed, and what it normalises it says, in the notes it returns.

No record names a file as it arrived, and no file in the library is named so: a name, a folder or a
container title can tell where a file came from. An original a version keeps, a source describes or
an extra was packaged from is named by library_original_name(), original.<ext>; the copy of a
subtitle file that came with it by subtitle_copy_name(), subtitle-<n>.<lang>[.forced][.sdh].<ext>;
and the probe a source keeps is the tool's output with the two edits scrub_probe() makes. The name a
file arrived under is read for what it claims — its labels and its numbering — and the record keeps
those values, never the name.

The order a version's folder is written in, which only the writer can keep:

  version.json        version_record(), then json_bytes()
  checksums.sha256    checksums(): version.json and every package file
  package.json        package_record(), holding the checksums file's hash
  .complete           complete(): sha256:<hex> of package.json, written last

A package adopted from a store whose files nobody could read through in the time there was — a
migration of many terabytes — is recorded with its checksums pending: package_record(pending=True)
counts the files and their bytes and names no hash, no checksums.sha256 is written, and .complete
names that package.json. fill_checksums() closes the chain later: it hashes every file, and returns
the checksums file with the package.json and the .complete that name it, to be written in that order.

A subtitle attached to a version after its package completed (ATTACHED_SUBTITLE_RE) is written by
none of these writers and named by none of these records: it is no file of the package, so
chain_problems() and fill_checksums() leave it out of the chain, and a full check holds its bytes to
its name.

The original a version is established with is no link of that chain — its source record's fixity
covers it, and it is deleted later — and goes in under library_original_name() once the rest is
built: renamed last into the staged folder, which then goes into place whole. A version taken in
before anything packaged it is version.json and its original alone; its package is added later, in
the same order.

A source folder: source.json from source_record() (with the probe it returns, written beside it as
ffprobe.json), a copy of each subtitle file that came with the original under the name
sidecar_entry() gives it, then the checksums.sha256 that lists exactly those files. Nothing else that
sat beside the original is copied: NFO text routinely names where a file came from. An extra's
folder: extra.json from extra_record(), the package, then the chain as a version's, its checksums
over extra.json and every package file. chain_problems() checks a folder written that way.

Piped into a pod behind a tool that uses it (cat libv2_records.py tool.py | python3 - …), this
file runs as part of that tool, so it defines no main and runs nothing when it is read.
"""
import array, collections, copy, datetime, hashlib, itertools, json, os, re, shutil, stat, struct, subprocess, sys, threading, time, uuid

# The version of what this module writes. A change to the shape of a record it builds is a new
# value, and the copy a writer vendors names the one it was taken at. 2: no record names a file as
# it arrived, and a source copies only the subtitle files that came with its original. 3: a source
# covers the episodes its file holds as the database linked them, and its naming reads a file of
# several episodes as the catalog's scanner does, from the first to the last. 4: a package's checksums
# can be pending (package_listing, checksums and package_record with pending, fill_checksums), and
# chain_problems() reads such a chain. 5: package_files() and fill_checksums() read several files at a
# time (jobs). 6: a subtitle attached to a version after its package completed is no file of the
# package (attached_subtitle): chain_problems() and fill_checksums() leave it out of the chain, and a
# full check holds its bytes to its name. Every record 5 and 6 write is the one before. 7: a subtitle
# whose manifest entry says the stream it was made from is for the hard of hearing (hearingImpaired:
# its disposition said hearing_impaired or captions) is sdh by that disposition, as the stream is in
# its source's essence; a manifest that says nothing of it gives the record it gave. 8: a video
# rendition whose manifest entry says its init segment carries the original's HDR10 static metadata
# (hdr10Metadata: its mdcv and clli boxes) says so in its record, and the package's essence has the
# HDR10 metadata a source had when every rendition in PQ, the top one among them, says so, as when its
# top rendition is the original's own stream in PQ; an audio rendition whose entry says the stream it
# was made from is a commentary
# (commentary: its disposition said comment) or for the visually impaired (visualImpaired:
# visual_impaired or descriptions), and a subtitle whose entry says its stream is a commentary
# (commentary), are for that by their disposition, as the stream is in its source's essence; a
# manifest that says none of it gives the record it gave. 9: a title that says its track is no
# commentary — "No commentary", "without the director's commentary", "Kommentarlos", "ohne
# Kommentar", "sans commentaire" — makes it none (says_commentary): its words were read as one, in
# a source's streams and a package's renditions alike. A source recorded before keeps the essence it
# was written with. 10: a subtitle whose manifest entry names the styled original the package keeps
# beside it — the ASS/SSA script its text and styles came in (styled: {path, format}) — names it in its
# record too (styled_original), and the font files a manifest lists (fonts: [{path, format, names,
# sourceStreamIndex}]) are listed in the package's record (font_file); the package's essence has styled
# subtitles and fonts when it carries them, for every stream of its source that has them where the
# source's streams are known (package_essence). A manifest without them gives the record it gave. An
# attachment is a font by a MIME type that names one in any of the words a font's carries (font,
# opentype, truetype, sfnt), by a font's file name (.ttf .otf .ttc .woff .woff2), or, where neither says
# so and no picture's MIME type says otherwise, by its first bytes — a font's signature (attachment_role;
# attachment_heads reads them, and the stream then says it: signature) — in a source and as a package
# carries it alike, so no font goes uncounted with its original. 11: a video rendition whose manifest
# entry says its own stream carries closed captions (closedCaptions: CEA-608/708 in its SEI, as the
# packager read them from its frames) says so in its record, and the package's essence has closed
# captions when its top rendition says so (package_essence), where it had none whatever it carried; a
# rendition keeps the caption windows it was read in (captionWindows: {at, start, end, frames,
# captions}) and how far its times run ahead of its original's (timestampOffset), what its video
# shows, kept for a later day. A manifest that says nothing of them gives the record it gave. A
# source's picture whose caption windows were read (captions: caption_windows) keeps them
# (captionWindows), and its essence knows its captions where they tell them (closedCaptionsKnown); one
# they weren't read of says what the probe says, which can't tell none from not seen. A manifest's scan
# — what the transcoder made of the picture as far as fields go — is the package's (scan: done, found
# and how) and its essence's done of it (scan). The deletion gate does not use the package's captions:
# an original that has closed captions, or whose captions are not known, is kept (closedCaptions);
# and an original in fields, read widely (in_fields), is kept whatever was done to make its package
# progressive (interlaced): no word of what a scan says was done lets one go. A stream that is closed captions of its
# own (eia_608, c608, c708) and a picture whose packets carry a caption signature (captionSignature) carry
# them, known; a window that counted interlaced frames (interlacedFrames) puts its picture in fields; a
# file off the closed lists of how captions and fields are carried (offList) knows neither, and is kept;
# and a deletion event's read (captionsRead) tells what its record did not (essence_as_read). 12: windows are
# samples, so they no longer tell none: a source's essence knows it has no captions only where, beside its windows,
# a scan of every packet of its picture found no signature of them (captionScan: caption_scan, asked for when a
# deletion is considered), and so does a deletion's read (captionsRead's scan). The scan is kept where it was complete
# or found one, never one cut short that found none; and the windows name the file they were read of
# (captionSizeBytes, captionQh1), as the scan does. A record that 11 wrote reads as it
# did, and what its windows, or its captionSignature false, said of none is not known to the gate, which keeps the
# original. 13: a package's scan keeps what makes its read-through a proof that the original has no fields, where its
# manifest says it: the form of its values, the stream it read, the frames judged and those the decoder marks as
# interlaced (verified: form, streamIndex, codec, determined, interlacedFrames). A manifest without them gives the
# record it gave. One that gives a value of its scan that can't be read, and so can't be kept, no longer reads as one
# that left it out: its read-through is not ok (verified.ok null), and a scan that is no object, or says neither what
# was done nor what was found, found unknown (scan_block). 14: the deletion gate computes what it compares, both sides
# of it, from the records and the kept probe, and is one answer for every reader (version_gate). A scan of a picture's
# packets says whether they carry HDR10+ and the sha256 of the whole file (form 2 of the plan's scan), a read-through
# (verified) the same sha256, and the scan where what it read ends in the file (endsAt); a picture in PQ whose probe
# lists HDR10+ says so (hdr.format hdr10plus); and a package says
# which sources it was made of, where its manifest does (sourceIds). 15: a window that decoded too few frames, as where
# the seek in a transport stream lands between two keyframes, is read once more and further (the plan's again), and a
# picture in Matroska whose sound runs on after it ends where its own tag says (the plan's soundTail): plan_of. 16: a scan
# of a picture's packets says where what it read ends only after a look at a Matroska file's attachments and cues, and past
# zeros that are read as such (form 3 of the plan's scan; contents_end is given the probe); a picture whose codec's tag alone
# says Dolby Vision has it (hdr.format, essence.dolbyVision: dolby_vision); and a sound and a subtitle of a package say which
# sources they were made of, where its manifest does (sourceIds). 17: more is known of what an original has, so a record says it: a sound
# is lossless in any pcm_* but alaw and mulaw, s302m, wmalossless, mp4als and tak (lossless); a picture has Dolby Vision by a transport
# stream's tag too, and two views by a stereo_mode tag in any case, by a Stereo 3D entry without a type (unknown) and by the views its
# codec lists (multiview: stereo3d). A record written before that says otherwise is not its probe's to the gate, until it is written
# again. And a scan says where what it read ends only after a look at an MP4's tables and where they say its samples lie, at a Matroska
# file's tracks and its tags' binaries and at an AVI's index, and says how many chapters a Matroska file holds and what the first frame
# says of its light (form 4 of the plan's scan). 18: a scan of a picture's packets is complete only where two readers saw as many of them, of
# as many bytes, and a transport stream has none behind the last, where the read of its first frame and each of the walk through the file got all it asked for, and where the file's bytes were hashed to its size; and a file whose
# change time is another after a read than before it is another file, for a scan and for windows (caption_scan, file_identity). The shape of
# a scan, its form and the plan are those of 17. 19: the deletion gate names two losses it did not: a lost frame rate of
# an original whose rate varies (frameRate, held to its r_frame_rate and its average) and lost colour detail (chroma: 4:4:4
# or 4:2:2 gone to 4:2:0, or a pix_fmt not known). A reader that keeps a verdict under this number asks it again. What
# the module writes, the plan and the shape of a scan are those of 18. 20: a package says where its renditions start (startMs), how many
# pictures a video rendition has (pictures) and how many lines a subtitle and its script have, and how many of them have no text (cues, emptyCues), where its
# manifest does; a scan counts the lines of the file's subtitle streams and says when its picture and its sounds start (subtitles, starts: form 5 of the plan's
# scan, and one of form 4 that found no captions counts as none); and the deletion gate holds the ones to the others: a sound that doesn't start where it did (soundStart), pictures that are missing (pictures), which no deletion
# accepts, and lines of a subtitle that are (subtitleCues). A manifest without them gives the record it gave, and its original stays.
LIBV2_RECORDS = 20

NS = uuid.uuid5(uuid.NAMESPACE_URL, "https://zaentrum.github.io/schemas/library")
PACKAGE_DIRS = ("hls", "subs", "trickplay", "trailers")
# An extra's package is a version's without trailers: a trailer of its own is an extra.
EXTRA_DIRS = ("hls", "subs", "trickplay")
SUMS = "checksums.sha256"
OS_ARTEFACTS = re.compile(r"^(\.DS_Store|\._.*|Thumbs\.db|desktop\.ini|@eaDir|\.@__thumb|#recycle|\.AppleDouble)$")
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
TIMESTAMP_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$")
SEGMENT_KINDS = {"intro", "recap", "credits", "preview", "commercial", "other"}
# The command a source record's ffprobe.json is the output of, but for the edits scrub_probe() makes.
FFPROBE_ARGS = ("-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", "-show_chapters")
# The names the library gives an original (library_original_name) and the copy of a subtitle file that
# came with it (subtitle_copy_name): nothing of the name either arrived under, and only [a-z0-9.-].
ORIGINAL_NAME_RE = re.compile(r"^original(-[0-9]+)?\.[a-z0-9]{1,8}$")
SUBTITLE_COPY_RE = re.compile(r"^subtitle-[0-9]+\.[a-z]{2,8}(\.forced)?(\.sdh)?\.[a-z0-9]{1,8}$")
# A subtitle attached to a title after its package completed — made from its audio or from another of
# its subtitles, or found elsewhere — lies in the subs/ of the version it was attached to, beside the
# package's own, named by its bytes: subs/attached-<sha256>.<language>[.forced][.sdh].vtt, <sha256> the
# hex sha256 of the file and <language> its BCP 47 tag in lower case. katalog-manager writes it, and a
# new version of the same file gets a copy. It is no file of the package: package.json and the
# checksums were written when the package completed, and nothing rewrites them for it, so its name is
# its check. Only a version folder holds one, directly in its subs/; the name anywhere else is any
# other file's.
ATTACHED_SUBTITLE_RE = re.compile(r"^subs/attached-([0-9a-f]{64})\.[a-z0-9]+(-[a-z0-9]+)*(\.forced)?(\.sdh)?\.vtt$")
# The values HLS gives VIDEO-RANGE, as a video rendition's videoRange keeps them.
VIDEO_RANGES = ("SDR", "PQ", "HLG")
# What a package's font file is, by its bytes: TrueType, OpenType with CFF outlines, a collection of
# either, WOFF and WOFF2. A file of a font attachment whose bytes are none of them has no format.
FONT_FORMATS = ("ttf", "otf", "ttc", "woff", "woff2")
# A font's signature, its first four bytes, and the format it says (font_signature).
FONT_SIGNATURES = {b"\x00\x01\x00\x00": "ttf", b"true": "ttf", b"OTTO": "otf", b"ttcf": "ttc", b"wOFF": "woff",
                   b"wOF2": "woff2"}
# How many of an attachment's first bytes attachment_heads reads, and how long it waits for them, in seconds:
# ffmpeg opens the file and reads its header for them, which a stalled storage can hold up for good.
HEAD_BYTES = 16
HEAD_TIMEOUT = 120


class AttachmentTimeout(Exception):
    """attachment_heads got no first bytes of an attachment within HEAD_TIMEOUT. What the attachment is
    can't be told then — a font by its bytes alone is none to a record without them — so a writer records
    no source of the file this time rather than one that may not count a font it holds."""


# Closed captions (EIA/CEA-608/708) are in a video stream itself — an A53 cc_data with each picture, in
# an H.264 or HEVC SEI or an MPEG-2 picture's user data — and nothing in a container says so: ffprobe
# gives a stream's closed_captions (7.1) only once it has decoded a frame of it, and (9.0) not at all.
# What tells is the decoder's own reading, the side data it exports with each frame that carries them:
# caption_windows decodes CAPTION_PACKETS packets of an original's picture in each window of the plan
# (library/v2/caption-windows.json, the shared gate block's CAPTION_PLAN), over the plan's span the gate knows
# without reading (plan_of: the probe's picture start_time + duration): the start, then 10, 30, 50, 70 and 90 %
# of it, each but the start at most CAPTION_TAIL_S short of its end, each from the keyframe the seek lands on
# and read within CAPTION_TIMEOUT seconds under the plan's bounds; a picture whose places lie closer than a
# window reaches (plan_short, by the gop of its first CAPTION_GOP_PACKETS packets) is read whole. An encoder
# may write caption data only where there is text, so the first frames of a programme whose captions start
# later carry none. A window tells only where it decoded at least CAPTION_MIN_FRAMES frames (half its
# packets, and 24 at least) and landed at its place by the plan's slack. A record keeps each window as
# caption_window makes it, {at, start, end, frames, captions}: the fraction it is at, the presentation seconds
# its decoded frames cover, how many were decoded — none: the window could not be read, its captions false
# says nothing — and whether one carried captions, and of the frames it decoded how many were interlaced
# (interlacedFrames) and how many repeat a field (repeatFrames), and keyframeBefore where its packets showed
# its first frame's keyframe the last before its place; a whole read keeps whole and its packets;
# and beside them the span the read measured (captionSpan: its start's first frame to the end of the last
# video packet) and its gop (captionGop). A package's renditions are read at the same times, for what their
# video shows. A window whose ffprobe exits with an error, or whose first frame is not at its place by the
# plan's slack (window_lands), failed: it landed elsewhere.
# How many packets picture_span reads from the last keyframe for the picture's end: past a group of
# pictures of any stream; a read that reaches this many did not land near the end.
SPAN_PACKETS = 2000
# How far after a window's first frame its keyframe may lie (an open group's leading pictures come before it),
# and how near its place the packets listed from it must reach (keyframe_before).
KEY_LEAD = 1.0
CAPTION_SIDE_DATA = "ATSC A53 Part 4 Closed Captions"
# What says a picture's packets carry closed captions is the plan's (its scan's signatures, caption_scan): of an
# MPEG-1 or MPEG-2 picture, user data after its start code with A53 (GA94, type 3), DVD (CC 0x01 0xF8), SCTE-20
# (type 3, 0x01) or Dish Network (type 5, 0x02) captions - all four forms an ffmpeg's MPEG-2 decoder reads; its
# releases 4.4 and 7.1 read the first three alone, 9.0 the fourth too, so what a decoded window shows of them hangs
# on the release, and the scan does not -, and the forms none of them reads: the two ReplayTV recorders write, those
# of Divicom, of DirecTV and of a GXF file, and GA94's other line 21 data (types 4 and 5); of H.264, HEVC and AV1, A53
# in an ITU-T T.35 message (country 0xB5, provider 0x0031, GA94, type 3) and GA94's types 4 and 5; of H.264 and HEVC
# DirecTV's T.35 message too (provider 0x002F, type 3), held to its place in an SEI message: its payload type (4) and
# size before it, five fixed bytes in all, where the message's own four would be met by chance in every few GB. What
# no signature finds is named in the plan (scan.words.notSeen). caption_scan reads every packet of the picture
# SIGNATURE_CHUNK bytes at a time.
SIGNATURE_CHUNK = 8 << 20


class CaptionsTimeout(Exception):
    """caption_windows got no answer of a window of a picture's frames within CAPTION_TIMEOUT. Whether it carries
    closed captions can't be told then, so a writer records no source of the file this time rather than
    one that says it carries none."""


# What a package's video is as far as fields go, as the transcoder's contract says it (scan) and the
# manifest keeps it: what was done (done) — a film at its own frames (inverse-telecine), whole frames as
# found (progressive), video deinterlaced at the field rate (deinterlaced-field, one frame a field) or
# at the frame rate (deinterlaced-frame, every second moment dropped), HEVC field pictures kept as they
# are (fields-kept), film and video field-matched at the source's rate (field-matched), fields too few
# to make a source over left as they are (fields-left), nothing to do (none), or an examination that
# told nothing (unexamined) — and what the picture was found to be (found): the words the transcoder
# says them in. A word not known here is kept as it is. The deletion
# gate lets no original in fields go by a word of done. It reads found: any word but progressive, one not
# known here among them, says the original is in fields (in_fields); and progressive proves that it is not
# only by a read-through of that very original (frames_proven).
SCAN_DONE = ("inverse-telecine", "progressive", "deinterlaced-field", "deinterlaced-frame", "fields-kept",
             "field-matched", "fields-left", "none", "unexamined")
SCAN_FOUND = ("fields", "film", "telecine", "mixed", "progressive", "unknown", "field-pictures", "unexamined")
# The words of a scan a record keeps beside done and found; the counts of the examination of a sample
# (idet: as the frames are, after fieldmatch, the 3:2 blocks, and its windows by what each saw); and what
# the read-through of the whole title found (verified), as the transcoder writes them, with what makes it a
# proof: the number of the meanings its values have (form), the stream it read (streamIndex, codec), the size and
# the qh1 of the file it read (sizeBytes, qh1), how many frames were judged at all (determined) and how many the
# decoder itself marks as interlaced (interlacedFrames), which no writer gives yet. What each value means, in
# which unit and under which limit, is library/v2/package.schema.json's to say. Each is kept where it is one,
# and left out where not.
SCAN_WORDS = ("judgedBy", "fieldOrder", "order", "orderBy", "frameRate", "filter")
SCAN_COUNTS = ("frames", "tff", "bff", "progressive", "undetermined", "repeatedTop", "repeatedBottom",
               "matchedCombed", "matchedDetermined", "matchedRun", "cadenceBlocks", "otherBlocks", "blindBlocks")
SCAN_WINDOWS = ("film", "video", "whole", "unsure", "detail")
VERIFIED_WORDS = ("why", "sampleDone", "sampleFound")
VERIFIED_COUNTS = ("frames", "chunksInFields", "otherOrder", "offCadence", "repeats", "matchedUnsure", "combedOut",
                   "combedOutRun", "droppedDistinct", "uncertainCycles", "seen", "blindRun", "leading", "packets",
                   "sizeBytes", "form", "streamIndex", "determined", "interlacedFrames")
VERIFIED_FLAGS = ("ok", "complete")


# ---------------------------------------------------------------- small helpers
def did(*parts):
    """A generated id: the same inputs always give the same id, so a re-run writes the same tree."""
    return str(uuid.uuid5(NS, ":".join(str(p) for p in parts)))


def sha_bytes(b):
    return "sha256:" + hashlib.sha256(b).hexdigest()


def json_bytes(doc):
    """A record as it is written: two-space indent, UTF-8, one trailing line break."""
    return (json.dumps(doc, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def sha_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def qh1(p):
    """sha256(first 64 KiB || last 64 KiB || uint64be(size)): cheap proof a large file is the one
    recorded, two reads however big the file is."""
    with open(p, "rb") as f:
        return qh1_of(f)


def qh1_of(f):
    """qh1() of the open file f, from what it is open on, whatever its path names by now."""
    size = os.fstat(f.fileno()).st_size
    h = hashlib.sha256()
    for at in (0, size - 65536) if size > 65536 else (0,):
        f.seek(at)
        left = 65536
        while left and (part := f.read(left)):
            h.update(part)
            left -= len(part)
    h.update(size.to_bytes(8, "big"))
    return "sha256:" + h.hexdigest()


# How many bytes of a file may lie in parts no reader of its one film looks into - free boxes, void elements, junk, data no
# stream's table names - before it may hold another film: what tools leave there for later is less. And how many may be
# metadata around the tables, tags and a cover among them, or the index of a Matroska file (its cues). Zeros hold nothing, and
# are read to say so: how many of them may lie where a tool kept room for an index, or behind an MP4's last box.
UNSEEN_MAX = 1 << 16
METADATA_MAX = 1 << 20
ZEROS_MAX = 1 << 24
# What a track of an MP4 may be (the types in its stsd) for its table of sizes to say how long its samples are: pictures, sounds
# and text that lie in it packet by packet. Of an uncompressed sound a reader takes the size from the sound's description, and
# the table may say another, one channel's perhaps. A type that is not here is taken for such a one.
PACKET_PICTURES = (b"avc1", b"avc3", b"hvc1", b"hev1", b"dvh1", b"dvhe", b"dva1", b"dvav", b"dav1", b"av01", b"vp09", b"mp4v")
PACKET_SOUNDS = (b"mp4a", b"ac-3", b"ec-3", b"ac-4", b"alac", b"fLaC", b"Opus", b"dtsc", b"dtsh", b"dtsl", b"dtse", b"mlpa")
PACKET_TEXTS = (b"tx3g", b"text")
# The boxes of an MP4 track's tables (its stbl) that are tables, each as (the length of what stands before its entries, the length of
# an entry); and those that say what the track is. A box that is none of them is one no reader looks into.
TABLES = {b"stts": (8, 8), b"ctts": (8, 8), b"stss": (8, 4), b"stps": (8, 4), b"stsh": (8, 8), b"stsc": (8, 12), b"stsz": (12, 4),
          b"stco": (8, 4), b"co64": (8, 8), b"sbgp": (12, 8), b"sdtp": (4, 1)}
TRACK_ABOUT = (b"stsd", b"sgpd", b"cslg", b"subs", b"saiz", b"saio", b"stdp", b"padb")


def zeros(f, at, end):
    """Whether every byte of the open file f from at to end is there and 0."""
    f.seek(at)
    while at < end:
        part = f.read(min(1 << 20, end - at))
        if not part or part.count(0) != len(part):
            return False
        at += len(part)
    return True


def boxes(f, at, end):
    """The boxes of an MP4 from at to end of the open file f, (type, where it starts, the length of its head, its length)
    each. It stops before one that is none: a type that is no printable text, no length, or an end past end."""
    while at + 8 <= end:
        f.seek(at)
        head = f.read(16)
        length, kind, least = int.from_bytes(head[:4], "big"), head[4:8], 8
        if length == 1:
            length, least = int.from_bytes(head[8:16], "big") if len(head) == 16 else 0, 16
        if not all(32 <= c < 127 or c == 0xa9 for c in kind) or not least <= length <= end - at:
            return
        yield kind, at, least, length
        at += length


def numbers(raw, wide=4):
    """The numbers in raw, each of 4 or 8 bytes, the first byte the greatest; what is left over is none."""
    out = array.array("Q" if wide == 8 else "I", raw[:len(raw) // wide * wide])
    if sys.byteorder == "little":
        out.byteswap()
    return out


def samples_in(raw):
    """(the size of every sample or 0, how many there are, the size of each) of a table of an MP4's track (raw, the content of its
    stsz): the first of all alike, the last of others. No sample of one that can't be read."""
    each, count = int.from_bytes(raw[4:8], "big"), int.from_bytes(raw[8:12], "big")
    if each:
        return each, count, ()
    return (0, count, numbers(raw[12:12 + 4 * count])) if len(raw) >= 12 + 4 * count else (0, 0, ())


def track_tables(f, at, end):
    """(bytes its samples take, [(start, end) of each of its chunks in the file], metadata, unseen) of one MP4 track by its tables (its
    stbl, whose content is at to end). A chunk is where stco or co64 says it starts, and as long as the samples stsc puts into it are by
    stsz; one the tables don't tell whole is none. Metadata says what the track is (TRACK_ABOUT). Of a table (TABLES) are the entries it
    says it has, no more than the track has samples; what else lies in it, and any other box, is not seen."""
    found, metadata, to = {}, 0, at
    lengths, other = [], 0
    for kind, start, head, length in boxes(f, at, end):
        to = start + length
        if kind in TABLES:
            f.seek(start + head)
            lengths.append((kind, length - head, f.read(16)))
            if kind in (b"stsz", b"stsc", b"stco", b"co64"):
                f.seek(start + head)
                found.setdefault(kind, f.read(length - head))
        elif kind in TRACK_ABOUT:
            metadata += length
        else:
            other += length
    each, count, sizes = samples_in(found.get(b"stsz", b""))
    unseen = other + end - to
    for kind, length, start in lengths:
        before, entry = TABLES[kind]
        before += 4 * (kind == b"sbgp" and start[:1] == b"\1")
        many = count if kind == b"sdtp" else 0 if kind == b"stsz" and each else int.from_bytes(start[before - 4:before], "big")
        unseen += max(0, length - before - entry * min(many, count))
    wide = 8 if b"co64" in found else 4
    listed = lambda raw, entry: raw[8:8 + entry * int.from_bytes(raw[4:8], "big")]  # noqa: E731
    starts, runs = numbers(listed(found.get(b"co64" if wide == 8 else b"stco", b""), wide), wide), numbers(listed(found.get(b"stsc", b""), 12))
    ends = [0, *itertools.accumulate(sizes)] if not each else None
    chunks, sample = [], 0
    for i in range(0, len(runs) - 2, 3):
        for chunk in range(runs[i], min(runs[i + 3] if i + 3 < len(runs) else len(starts) + 1, len(starts) + 1)):
            if not chunk or sample + runs[i + 1] > count:
                break
            length = each * runs[i + 1] if each else ends[sample + runs[i + 1]] - ends[sample]
            chunks.append((starts[chunk - 1], starts[chunk - 1] + length))
            sample += runs[i + 1]
    return each * count if each else sum(sizes), chunks, metadata, unseen


def bytes_named(chunks, data):
    """How many bytes of an MP4's data (data, [(start, end)] of each mdat) its tracks' chunks name, each byte once: two tracks of the
    same bytes name no more than one does, and a place outside the data names none of it."""
    named = 0
    for at, end in data:
        for start, to in chunks:
            start, to = max(start, at), min(to, end)
            named += max(0, to - start)
            at = max(at, to)
    return named


def chunks_end(f, at, end, quick):
    """Where the last byte ends that the tables of one MP4 track (its stbl, whose content is at to end) name, in bytes from the
    file's start, 0 where they name none: each chunk from where stco or co64 says it starts, as long as the samples stsc puts into
    it are by stsz. None where that can't be told: a table that is missing, there twice or cut short, samples left over or too few,
    a table of what lies beside them (saio), a track that is not known to be packets (stsd: PACKET_PICTURES, PACKET_SOUNDS,
    PACKET_TEXTS), a sound each sample of which lasts one tick (stts), as an uncompressed one's do and which is read as one, or one
    size for all samples that may be no size: 1, or any in a file of QuickTime's own brand (quick), which writes a channel's of
    some sounds."""
    found, codes = {}, []
    for kind, start, head, length in boxes(f, at, end):
        if kind in found or kind == b"saio":
            return None
        if kind == b"stsd":
            codes = [x[0] for x in boxes(f, start + head + 8, start + length)]
        if kind in (b"stsd", b"stts", b"stco", b"co64", b"stsc", b"stsz"):
            f.seek(start + head)
            found[kind] = f.read(length - head)
    wide = 8 if b"co64" in found else 4
    starts, runs, sizes = found.get(b"co64" if wide == 8 else b"stco", b""), found.get(b"stsc", b""), found.get(b"stsz", b"")
    times = found.get(b"stts", b"")
    if len(found) != 5 or min(len(starts), len(runs), len(times)) < 8 or len(sizes) < 12:
        return None
    number = lambda raw, i, n=4: int.from_bytes(raw[i:i + n], "big")  # noqa: E731
    if not codes or number(found[b"stsd"], 4) != len(codes) or not set(codes) <= {*PACKET_PICTURES, *PACKET_SOUNDS, *PACKET_TEXTS} \
            or len(times) < 8 + 8 * number(times, 4):
        return None
    if set(codes) & set(PACKET_SOUNDS) and {number(times, i) for i in range(12, 8 + 8 * number(times, 4), 8)} == {1}:
        return None
    chunks, each, count = number(starts, 4), number(sizes, 4), number(sizes, 8)
    if len(starts) < 8 + wide * chunks or len(runs) < 8 + 12 * number(runs, 4) or not each and len(sizes) < 12 + 4 * count \
            or each == 1 or each and quick:
        return None
    runs = [(number(runs, i), number(runs, i + 4)) for i in range(8, 8 + 12 * number(runs, 4), 12)]
    out = chunk = sample = 0
    for n, (first, many) in enumerate(runs):
        if first != chunk + 1:
            return None
        for chunk in range(first, runs[n + 1][0] if n + 1 < len(runs) else chunks + 1):  # noqa: B020
            if chunk > chunks or sample + many > count:
                return None
            length = each * many if each else sum(number(sizes, 12 + 4 * i) for i in range(sample, sample + many))
            out, sample = max(out, number(starts, 8 + wide * (chunk - 1), wide) + length), sample + many
    return out if chunk == chunks and sample == count else None


def zeros_are_nothing(f, end, moov, tables, kinds):
    """Whether nothing in an MP4 says that a part of it lies behind end, where its last box ends: its boxes (kinds) are those of
    a plain movie, the movie's own (moov) has no table of fragments, items or chunks beside its tracks' tables (tables), and every
    chunk of those ends before (chunks_end). A sum alone would let the samples of a sound lie there, and its own bytes, which
    no table names then, stand in for them."""
    if not kinds <= {b"ftyp", b"moov", b"mdat", b"free", b"skip", b"wide"}:
        return False
    at, beside = moov[0], b""
    for start, to in [*sorted(tables), (moov[1], moov[1])]:
        f.seek(at)
        beside, at = beside + f.read(max(0, start - at)) + b"\n", to
    brand = next(((start, n) for kind, start, _, n in boxes(f, 0, end) if kind == b"ftyp"), None)
    f.seek(brand[0] if brand else 0)
    quick = not brand or b"qt  " in f.read(min(brand[1], METADATA_MAX))
    ends = [chunks_end(f, *of, quick) for of in tables]
    return not any(x in beside for x in (b"iloc", b"mvex", b"stco", b"co64")) and all(x is not None and x <= end for x in ends)


def movie_end(f, size):
    """contents_end of an MP4. A second ftyp or moov starts another movie, which no reader of the first sees. What its
    tracks' tables don't name of its data (mdat), each byte of it counted once (bytes_named), and every other box, is not seen: a film
    in a free box, among the tables too (track_tables), in data of
    its own, or in fragments, whose samples are in no table. Of the movie's own box what is no table is metadata. Zeros
    behind its last box, up to ZEROS_MAX, are nothing, and the file ends behind them - but where its tables name more than its
    data holds, or a place in them (zeros_are_nothing): the zeros stand for what is missing then."""
    end, coded, unseen, metadata, movies, kinds, data = 0, 0, 0, 0, [], set(), []
    for kind, at, head, length in boxes(f, 0, size):
        if kind in (b"ftyp", b"moov") and kind in kinds:
            break
        kinds.add(kind)
        end = at + length
        if kind == b"mdat":
            coded += length - head
            data.append((at + head, end))
        elif kind == b"moov":
            metadata = length
            movies.append((at + head, end))
        else:
            unseen += length
    if not movies:
        return None
    moov = movies[0]
    for name in (b"trak", b"mdia", b"minf", b"stbl"):
        movies = [(at + head, at + length) for of in movies for kind, at, head, length in boxes(f, *of) if kind == name]
    tracks = [track_tables(f, *of) for of in movies]
    metadata += sum(x[2] for x in tracks) - sum(to - at for at, to in movies)
    unseen += sum(x[3] for x in tracks)
    if end < size <= end + ZEROS_MAX and sum(x[0] for x in tracks) <= coded and metadata <= METADATA_MAX \
            and zeros_are_nothing(f, end, moov, movies, kinds) and zeros(f, end, size):
        end = size
    named = bytes_named(sorted(chunk for x in tracks for chunk in x[1]), data)
    return end if unseen + coded - named <= UNSEEN_MAX and metadata <= METADATA_MAX else None


def elements(f, at, end):
    """The elements of a Matroska file from at to end of the open file f, (id, where it starts, the length of its head, its
    length) each. It stops before one that is none, gives no length (as a live stream's), or ends past end."""
    while at < end:
        f.seek(at)
        head = f.read(12)
        a = 9 - head[0].bit_length() if head else 9
        b = 9 - head[a].bit_length() if a <= 4 and len(head) > a else 9
        if b > 8 or len(head) < a + b:
            return
        most = (1 << 7 * b) - 1
        length = int.from_bytes(head[a:a + b], "big") & most
        if length == most or length > end - at - a - b:
            return
        yield head[:a], at, a + b, a + b + length
        at += a + b + length


EBML, SEGMENT, VOID, CLUSTER, CUES, ATTACHMENTS = (bytes.fromhex(x) for x in (
    "1a45dfa3", "18538067", "ec", "1f43b675", "1c53bb6b", "1941a469"))
ABOUT = tuple(bytes.fromhex(x) for x in ("114d9b74", "1549a966", "1654ae6b", "1043a770", "1254c367", "bf"))  # index, info, tracks, chapters, tags, checksum
ATTACHED_FILE, FILE_DATA = bytes.fromhex("61a7"), bytes.fromhex("465c")
FILE_ABOUT = tuple(bytes.fromhex(x) for x in ("467e", "466e", "4660", "46ae"))  # an attached file's description, name, MIME type, number
TRACKS, TRACK = bytes.fromhex("1654ae6b"), bytes.fromhex("ae")
CHAPTERS, EDITION, CHAPTER, TAGS, TAG, SIMPLE_TAG, TAG_BINARY = (bytes.fromhex(x) for x in ("1043a770", "45b9", "b6", "1254c367", "7373", "67c8", "4485"))


def below(f, at, end, through, kind):
    """The lengths of the elements of kind from at to end of a Matroska file, and in the elements of through there, however deep."""
    found, parts = [], [(at, end)]
    while parts:
        for of, start, head, n in elements(f, *parts.pop()):
            if of == kind:
                found.append(n)
            if of in through:
                parts.append((start + head, start + n))
    return found


def attached_in(f, at, end):
    """(files, metadata, unseen) of an element of attachments, whose content is at to end: how many attached files are in
    it, how many bytes say what they are (FILE_ABOUT), and how many are anything else than the data of each, once."""
    files, metadata, unseen, to = 0, 0, 0, at
    for kind, start, head, length in elements(f, at, end):
        to = start + length
        if kind != ATTACHED_FILE:
            unseen += length
            continue
        files += 1
        data, inner = 0, start + head
        for of, there, _, n in elements(f, inner, to):
            inner = there + n
            data += of == FILE_DATA
            metadata += n if of in FILE_ABOUT else 0
            unseen += 0 if of in FILE_ABOUT or of == FILE_DATA and data == 1 else n
        unseen += to - inner
    return files, metadata, unseen + end - to


def attachments_listed(probe):
    """How many attached files the probe of a Matroska file lists: its attachments, and the pictures it takes from one
    (the attached_pic disposition)."""
    return sum(st.get("codec_type") == "attachment"
               or st.get("codec_type") == "video" and gate_mark(gate_dict(st.get("disposition")).get("attached_pic"))
               for st in map(gate_dict, gate_list(gate_dict(probe).get("streams"))))


def chapters_in(f, size):
    """How many chapters the first segment of a Matroska file has, those of every edition, those in a chapter and those behind its
    clusters counted. A probe lists those of one time once, and none in a chapter."""
    whole = next(((at + head, at + n) for kind, at, head, n in elements(f, 0, size) if kind == SEGMENT), (0, 0))
    return len(below(f, *whole, (CHAPTERS, EDITION, CHAPTER), CHAPTER))


def segment_end(f, size, listed, streams):
    """contents_end of a Matroska file: its one segment, whose elements fill it. What is no cluster, no cue and no
    attached file is metadata (ABOUT, FILE_ABOUT) or not seen; so is what lies beside the files among its attachments
    (attached_in), and it has to have as many of those as the probe lists (listed), and as many tracks, in however many lists,
    as the probe has other streams (streams): a reader sees none of a kind it doesn't know, and no file that lies behind
    the clusters and in no index. A tag's binary, a font perhaps, is not seen either: no probe lists it. Its cues are held to a bound of their own, METADATA_MAX, as they may be anything. Room
    kept for an index before the first cluster, a void of zeros, is nothing, up to ZEROS_MAX in all. A second segment, or a file of
    another kind, is not of it."""
    end, unseen, metadata, whole, files, cues, room, clusters, tracks = 0, 0, 0, False, 0, 0, 0, 0, 0
    for kind, at, head, length in elements(f, 0, size):
        if kind == SEGMENT and not whole:
            to = at + head
            for of, start, h, n in elements(f, to, at + length):
                to = start + n
                clusters += of == CLUSTER
                metadata += n if of in ABOUT else 0
                cues += n if of == CUES else 0
                tracks += len(below(f, start + h, to, (), TRACK)) if of == TRACKS else 0
                unseen += sum(below(f, start + h, to, (TAG, SIMPLE_TAG), TAG_BINARY)) if of == TAGS else 0
                if of == ATTACHMENTS:
                    more = attached_in(f, start + h, to)
                    files, metadata, unseen = files + more[0], metadata + more[1], unseen + more[2]
                elif of == VOID and not clusters and room + n <= ZEROS_MAX and zeros(f, start + h, to):
                    room += n
                else:
                    unseen += 0 if of in (CLUSTER, CUES, *ABOUT) else n
            if to != at + length or files != listed or tracks != streams or cues > METADATA_MAX:
                return None
            whole = True
        elif kind == EBML and not at or kind == VOID:
            unseen += length
        else:
            break
        end = at + length
    return end if whole and unseen <= UNSEEN_MAX and metadata <= METADATA_MAX else None


def chunks(f, at, end):
    """The chunks of a RIFF file from at to end of the open file f, (id, where it starts, its length, a byte that makes it
    even included). It stops before one that ends past end."""
    while at + 8 <= end:
        f.seek(at)
        head = f.read(8)
        length = 8 + int.from_bytes(head[4:8], "little")
        length += length % 2 if at + length < end else 0
        if length > end - at:
            return
        yield head[:4], at, length
        at += length


AVI_CHUNK = re.compile(rb"rec |[0-9a-fA-F]{2}[a-zA-Z]{2}|ix[0-9]{2}")  # the name of a chunk of an AVI's data in its index


def no_index(raw, end):
    """How many bytes of an AVI's index (raw, the content of its idx1) are none: an entry is 16 bytes, the name of a chunk, its flags,
    where it starts and its length, behind the entry before it by a chunk's head at least and before end, where the data ends."""
    entries, last = 0, -8
    for kind, _, at, length in struct.iter_unpack("<4sIII", raw[:len(raw) // 16 * 16]):
        if AVI_CHUNK.fullmatch(kind) and last + 8 <= at and at + length <= end:
            entries, last = entries + 1, at
    return len(raw) - 16 * entries


def riff_end(f, size):
    """contents_end of an AVI: its first RIFF chunk and the ones that carry it on (AVIX). What is neither the list of its
    data (movi) nor an entry of its index (no_index) is not seen."""
    def form(at):
        f.seek(at + 8)
        return f.read(4)
    end, unseen = 0, 0
    for kind, at, length in chunks(f, 0, size):
        if kind != b"RIFF" or form(at) != (b"AVIX" if at else b"AVI "):
            break
        to = at + 12
        for of, start, n in chunks(f, to, at + length):
            to = start + n
            if of == b"idx1":
                f.seek(start + 8)
                unseen += no_index(f.read(n - 8), at + length)
            else:
                unseen += 0 if of == b"LIST" and form(start) == b"movi" else n
        if to != at + length:
            return None
        end = at + length
    return end if end and unseen <= UNSEEN_MAX else None


class WholeReads:
    """The open file f of size bytes, each read of which gives all it is asked for, or all there is up to size: OSError where one gives
    less. A disk that says a file ends where it doesn't would let a walk take an element for the last one."""

    def __init__(self, f, size):
        self.f, self.size = f, size

    def seek(self, at):
        return self.f.seek(at)

    def read(self, n):
        at = self.f.tell()
        got = self.f.read(n)
        if len(got) < min(n, self.size - at):
            raise OSError(f"{len(got)} bytes of {n} at {at}, in a file of {self.size}")
        return got


class TransportPackets:
    """The packets of a transport stream, told from its bytes as they are read (take, in their order): whether they are
    packets to the last one, and how many bytes of what they carry are of no stream its probe lists. The tables' own
    numbers (below 32), the maps of the first table of programmes, and stuffing are none's.

    With the picture's stream v and last, the place of the last packet a reader lists and the bytes of the packets from it on (packets_again),
    it tells too whether that reader came to the end of the picture (to_the_last): two readers one disk cuts at one place agree."""

    def __init__(self, probe, v=None, last=(None, 0)):
        self.at, self.head, (self.place, self.due) = 0, 0, last
        try:
            self.pid = int(str((v or {}).get("id")), 16)
        except ValueError:
            self.pid = self.place = None
        self.rest, self.step, self.first, self.sound, self.of = b"", None, 0, True, collections.Counter()
        self.known = {0x1fff}
        for st in (probe or {}).get("streams") or []:
            try:
                self.known.add(int(str(st.get("id")), 16))
            except (AttributeError, ValueError):
                pass

    def take(self, chunk):
        data = self.rest + chunk
        if self.step is None and len(data) >= 1024:
            self.step, self.first = next(((n, at) for n, at in ((188, 0), (192, 4), (204, 0))
                                          if all(data[at + i * n] == 0x47 for i in range(5))), (1, 0))
            self.sound = self.step > 1
            self.maps(data)
        if self.step is None or not self.sound:
            self.rest = data if self.step is None else b""
            return
        whole = len(data) // self.step * self.step
        body, self.rest = data[:whole], data[whole:]
        at = lambda i: body[self.first + i::self.step]  # noqa: E731
        self.sound = at(0).count(0x47) == whole // self.step
        self.of.update(zip(at(1), at(2), (c & 0x10 for c in at(3))))
        self.at += whole
        if self.place is not None and self.due >= 0:
            self.due_in(body, self.at - whole)

    def due_in(self, body, at):
        """Takes what the picture's packets in body, which starts at the byte at, carry of its stream from the last listed place on off what is
        due from there, until that is less than nothing. A demuxer's place is 188 bytes and the packet's step before the end of its 188."""
        begin = self.place - at + self.step - 188 - self.first
        if begin % self.step:
            self.place = None
            return
        for i in range(max(0, begin), len(body), self.step):
            p = body[i + self.first:i + self.first + 188]
            if (p[1] & 0x1f) << 8 | p[2] != self.pid:
                continue
            start = 4 + (1 + p[4] if p[3] & 0x20 else 0) if p[3] & 0x10 else 188
            if p[1] & 0x40:  # a unit starts: its head is 9 bytes, and as many more as the last of those says
                self.head = 9 + p[start + 8] if start + 8 < 188 else 1 << 20
            skipped = min(self.head, max(0, 188 - start))
            self.head -= skipped
            self.due -= max(0, 188 - start - skipped)
            if self.due < 0:
                return

    def to_the_last(self):
        """Whether the stream carries of the picture, from the last place listed on, exactly the bytes of the packets listed from there on:
        no unit of it lies behind them, and the last is whole. Two fields may come in a unit each and be one packet. False where that can't be
        told: no place was listed, or the bytes are no packets of a transport stream from the first on."""
        return bool(self.step and self.sound and self.place is not None and self.due == 0)

    def maps(self, data):
        """Takes the numbers of the programmes' maps from the first table of programmes in data."""
        for i in range(self.first, len(data) - 188, self.step):
            p = data[i:i + 188]
            if p[0] != 0x47 or (p[1] & 0x1f) << 8 | p[2] or not p[1] & 0x40 or not p[3] & 0x10:
                continue
            at = 4 + (1 + p[4] if p[3] & 0x20 else 0)
            at += 1 + p[at] if at < 188 else 0
            if at + 3 > 188 or p[at]:
                continue
            to = min(188, at + 3 + ((p[at + 1] & 0x0f) << 8 | p[at + 2]) - 4)
            self.known |= {(p[j + 2] & 0x1f) << 8 | p[j + 3] for j in range(at + 8, to - 3, 4)}
            return

    def end(self, size):
        """contents_end of the stream, size bytes of it taken."""
        unseen = sum(n for (a, b, carries), n in self.of.items() if carries
                     and (a & 0x1f) << 8 | b not in self.known and (a & 0x1f) << 8 | b >= 32) * 188
        return size if self.step and self.sound and not self.rest and unseen <= UNSEEN_MAX else None


def contents_end(f, name, size, probe):
    """Where what the probe and a scan of the packets see of the open file f ends, in bytes from its start: its size where
    the file is one film alone, and holds nothing they don't see but for UNSEEN_MAX bytes, and zeros that are read as such.
    A film put behind another, or
    into a part no reader looks at, is seen by nobody, and a decision about the file must not go by the first alone. None
    where that can't be told: by a container (name, its probe's format_name) nothing here walks - an MPEG programme
    stream -, or in a part that is no part of one. A transport stream is told by all of its bytes (TransportPackets)."""
    files = attachments_listed(probe)
    walk = {CONTAINERS[0]: lambda *a: segment_end(*a, files, len(gate_list(gate_dict(probe).get("streams"))) - files), CHAPTER_CONTAINER: movie_end, "avi": riff_end}.get(name)
    return walk(f, size) if walk else None


def ts(v):
    """RFC 3339 with an upper-case T and Z, or None."""
    if not v:
        return None
    s = str(v).strip().replace(" ", "T")
    if not re.search(r"(Z|[+-]\d\d:?\d\d)$", s):
        s += "Z"
    s = re.sub(r"([+-]\d\d)(\d\d)$", r"\1:\2", s)
    return s.replace("+00:00", "Z")


def is_moment(s):
    """Whether s is a timestamp as a record holds one: RFC 3339 with an upper-case T and Z, and a
    real moment."""
    if not s or not TIMESTAMP_RE.match(s):
        return False
    try:
        datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def ts_of_mtime(p):
    t = datetime.datetime.fromtimestamp(os.path.getmtime(p), datetime.timezone.utc)
    return t.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def num(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return None


def text(v):
    """A one-line string, or None: a record's fields never carry a line break."""
    if v is None:
        return None
    s = str(v).replace("\r", " ").replace("\n", " ").strip()
    return s or None


def ratio(v):
    return v if v and v not in ("0:1", "N/A") else None


def listdir(d):
    return sorted(n for n in os.listdir(d) if not OS_ARTEFACTS.match(n))


def walk_files(root):
    """Every file under root, relative to it, in a stable order and without OS artefacts."""
    out = []
    for base, dirs, files in os.walk(root):
        dirs[:] = sorted(x for x in dirs if not OS_ARTEFACTS.match(x))
        out += [os.path.relpath(os.path.join(base, f), root) for f in sorted(files) if not OS_ARTEFACTS.match(f)]
    return sorted(out)


def primary_language(raw):
    code = (lang(raw)[0] or "und").split("-")[0]
    return {"nb": "no", "nn": "no"}.get(code, code)


LANGUAGE_RE = re.compile(r"^([a-z]{2,3}(-[A-Za-z0-9]{2,8})*|und|zxx|mul)$")


def rendition_language(raw):
    """A package rendition keeps the code the media file carried ('eng'), not a normalised one: it
    describes the playlist as it was written. Only a code the format cannot hold is normalised."""
    r = str(raw or "").strip()
    return r if LANGUAGE_RE.match(r) else (lang(r)[0] or "und")


# ---------------------------------------------------------------- what a file name claims
QUALITY = re.compile(r"\b(Remux|Blu-?ray|DVD|WEB[A-Za-z-]*|HDTV|SDTV)[- ](\d{3,4}p)\b|\b(\d{3,4}p)\b", re.I)
EDITION_WORDS = [
    ("directors-cut", r"director'?s?[ ._-]?cut"), ("extended", r"\bextended\b"), ("unrated", r"\bunrated\b"),
    ("theatrical", r"\btheatrical\b"), ("special-edition", r"special[ ._-]?edition"),
    ("remastered", r"\bremaster(ed)?\b"), ("restored", r"\brestor(ed|ation)\b"), ("imax", r"\bimax\b"),
    ("final-cut", r"final[ ._-]?cut"),
]
# How a name numbers the episodes its file holds, read as the catalog's scanner reads a name, so that a
# source's naming says the range the catalog links the file's episodes by: S05E15, letter case aside, standing
# apart from the words around it — no letter, digit or underscore just before or after — and not followed by
# a digit; for a file of several, the episodes after it, each where the one before ends — S05E15E16,
# S05E15-E16 (or .E16, _E16, " E16"), S05E15-16, S05E15-E17, S05E15E16E17 — each after the one before, and
# at most MAX_COVERED episodes from the first to the last. A number after a dash that a p follows is none
# (S05E15-720p is the fifteenth episode in 720p), and neither is one a digit follows (S05E15-1080), one no
# higher than the one before, or one that would cover more than MAX_COVERED (S05E15-264); the token ends
# where it still stands apart (S05E15-E16x numbers the fifteenth alone). '1x05', which the scanner does not
# read, numbers one episode and never a range.
EPISODE_HEAD = re.compile(r"\bS(\d{1,2})E(\d{1,3})", re.I | re.A)
EPISODE_MORE = re.compile(r"(?:[ ._-]?E|-)(\d{1,3})", re.I | re.A)
EPISODE_NXN = re.compile(r"(?<![0-9a-z])(\d{1,2})x(\d{2,3})(?![0-9])", re.I)
# The most episodes one file covers, the first and the last among them.
MAX_COVERED = 10
DIGITS = "0123456789"


def medium_of(token):
    t = token.lower()
    return "web" if t.startswith("web") else "disc" if t in ("remux", "bluray", "blu-ray", "dvd") else \
        "broadcast" if t in ("hdtv", "sdtv") else "unknown"


def edition_word(t):
    if not t:
        return None
    for kind, pat in EDITION_WORDS:
        if re.search(pat, t, re.I):
            return kind
    return None


def labels(name, folder):
    hits = list(QUALITY.finditer(os.path.splitext(name)[0]))
    m = hits[-1] if hits else None
    fold_ed = None
    fm = re.search(r" - ([^()]+?) \(\d{4}\)$", folder or "")
    if fm and edition_word(fm.group(1)):
        fold_ed = fm.group(1).strip()
    return {
        "quality": m.group(0) if m else None,
        "medium": medium_of(m.group(1)) if m and m.group(1) else None,
        "resolution": ((m.group(2) or m.group(3)) if m else None),
        "edition": edition_word(name),
        "folderEdition": fold_ed,
    }


def episode_range(stem):
    """The first token of stem that numbers episodes as the catalog's scanner reads one (EPISODE_HEAD
    above): (where it starts, where it ends, its season, the first episode, the last) — the last the first
    for a file of one episode — or None."""
    word = lambda c: c in DIGITS or c == "_" or "a" <= c <= "z" or "A" <= c <= "Z"
    for m in EPISODE_HEAD.finditer(stem):
        end = m.end()
        if end < len(stem) and stem[end] in DIGITS:
            continue  # E1500: no episode of a season numbers so
        first = last = int(m.group(2))
        after, at = [], end
        while True:  # the episodes after the first, each where the one before ends
            x = EPISODE_MORE.match(stem, at)
            if not x:
                break
            n, nxt = int(x.group(1)), x.end()
            dashed = stem[at] == "-" and stem[at + 1] in DIGITS
            if nxt < len(stem) and (stem[nxt] in DIGITS or (dashed and stem[nxt] in "pP")):
                break  # -720p, -1080: no episode
            if n <= last or n - first + 1 > MAX_COVERED:
                break
            after.append((nxt, n))
            at, last = nxt, n
        for tok_end, tok_last in reversed([(end, first)] + after):  # the longest of it that stands apart
            if tok_end == len(stem) or not word(stem[tok_end]):
                return m.start(), tok_end, int(m.group(1)), first, tok_last
    return None


def naming(name):
    """How the file's own name numbered what it holds, read as the catalog's scanner reads it: a file of
    several episodes from its first to its last, episodeEnd the last. The name never says which ordering it
    used, so the scheme stays 'unknown' and only the numbers and the token itself are recorded."""
    stem = os.path.splitext(name)[0]
    tok, nxn = episode_range(stem), EPISODE_NXN.search(stem)
    if tok and not (nxn and nxn.start() < tok[0]):
        start, end, season, first, last = tok
        return {"scheme": "unknown", "seasonNumber": season, "episodeNumber": first,
                "episodeEnd": last if last != first else None, "raw": stem[start:end]}
    if nxn:
        return {"scheme": "unknown", "seasonNumber": int(nxn.group(1)), "episodeNumber": int(nxn.group(2)),
                "episodeEnd": None, "raw": nxn.group(0)}
    return None


# ---------------------------------------------------------------- the names the library gives
def _extension(name):
    """A file name's extension as a name in the library keeps it: lower-cased, when it is one to eight
    letters and digits, and bin when it is anything else or nothing."""
    ext = os.path.splitext(str(name or "").replace("\\", "/").rsplit("/", 1)[-1])[1][1:].lower()
    return ext if re.fullmatch(r"[a-z0-9]{1,8}", ext) else "bin"


def library_original_name(arrival_name: str, part: int | None = None) -> str:
    """The name the library gives an original: original.<ext>, or original-<part>.<ext> for one part
    of a version split into several, in part order from 1 — <ext> the extension of the name it arrived
    under, lower-cased when that is one to eight letters and digits, and bin when it is not. Nothing
    else of that name is kept. The same name is the original's in its version folder, its source
    record's file.name, the version's originalFiles and an extra's packagedFrom."""
    if part is not None and (not isinstance(part, int) or isinstance(part, bool) or part < 1):
        raise ValueError(f"a part of a version is numbered from 1, not {part!r}")
    return f"original.{_extension(arrival_name)}" if part is None else f"original-{part}.{_extension(arrival_name)}"


def subtitle_copy_name(n: int, language: str | None, forced: bool, sdh: bool, ext: str) -> str:
    """The name of the copy a source folder keeps of the nth subtitle file that came with its original
    (n from 1, in the order the catalog lists them): subtitle-<n>.<lang>[.forced][.sdh].<ext>, lang
    the BCP 47 primary language subtag of language, lower-cased ('ger' and 'de-CH' are de), or und when
    it names none, and ext the file's own extension, lower-cased, or bin when it is not one to eight
    letters and digits. It says only what the record says of the file, never the name it came with."""
    if not isinstance(n, int) or isinstance(n, bool) or n < 1:
        raise ValueError(f"the subtitle files of a source are numbered from 1, not {n!r}")
    primary = str(language or "").strip().replace("_", "-").split("-")[0]
    code = (lang(primary)[0] or "und").lower()
    if not re.fullmatch(r"[a-z]{2,8}", code):
        code = "und"
    return f"subtitle-{n}.{code}" + (".forced" if forced else "") + (".sdh" if sdh else "") + \
        f".{_extension('x.' + str(ext or '').lstrip('.'))}"


# ---------------------------------------------------------------- streams, as ffprobe reported them
TEXT_SUBS = {"subrip", "srt", "ass", "ssa", "webvtt", "mov_text", "text", "arib_caption"}
CLAIM_CODECS = [("truehd", r"truehd|true-hd|true hd"), ("dts-hd ma", r"dts[- .]?hd[- .]?(ma|master)"),
                ("dts", r"\bdts\b"), ("e-ac-3", r"e-?ac-?3|dd\+|ddp|dolby digital plus"),
                ("ac-3", r"\bac-?3\b|dolby digital(?! plus)"), ("flac", r"\bflac\b"), ("opus", r"\bopus\b"),
                ("aac", r"\baac\b")]
VARIANT_WORDS = re.compile(r"\b(Latin[ -]?American|LatAm|European|Castilian|Canadian|Brazilian|Portugal|"
                           r"Simplified|Traditional|Cantonese|Mandarin|Flemish|Swiss|Austrian|Mexican|"
                           r"Hong Kong|Taiwanese|Belgian|Qu[eé]b[eé]cois)\b", re.I)
RE_ENCODE = re.compile(r"handbrake|x264|x265|lavf|lavc|ffmpeg|nvenc|vaapi|qsv|mencoder|staxrip|shutter", re.I)


def title_variant(t):
    m = VARIANT_WORDS.search(t or "")
    return m.group(1) if m else None


def claim(title):
    if not title:
        return None
    t = title.lower()
    codec = next((c for c, pat in CLAIM_CODECS if re.search(pat, t)), None)
    m = re.search(r"\b([1-9])[.,]([0-2])\b", t)
    channels = f"{m.group(1)}.{m.group(2)}" if m else None
    return None if not codec and not channels else {"codec": codec, "channels": channels}


def claim_contradicts(c, codec, channels):
    if not c:
        return False
    actual = (codec or "").lower()
    family = {"truehd": ("truehd", "mlp"), "dts-hd ma": ("dts",), "dts": ("dts",), "e-ac-3": ("eac3",),
              "ac-3": ("ac3",), "flac": ("flac",), "opus": ("opus",), "aac": ("aac",)}
    bad = bool(c["codec"] and not any(actual.startswith(x) for x in family.get(c["codec"], ())))
    if c["channels"]:
        a, b = c["channels"].split(".")
        bad = bad or int(a) + int(b) != channels
    return bad


def dispositions(s):
    """The record's dispositions of a probe's stream. attachedPic marks what the closed lists' rule calls a cover
    (attached_picture) and nothing else - a cover its filename and mimetype tags alone mark among them, and not a
    stream the attached_pic disposition marks that is no cover -, so that a record's picture, its first video stream
    not marked attachedPic, is its probe's film (film_of)."""
    d = s.get("disposition") if isinstance(s.get("disposition"), dict) else {}
    out = {"default": bool(d.get("default")), "forced": bool(d.get("forced")), "original": bool(d.get("original")),
           "dub": bool(d.get("dub")), "commentary": bool(d.get("comment")),
           "hearingImpaired": bool(d.get("hearing_impaired")), "visualImpaired": bool(d.get("visual_impaired"))}
    if s.get("codec_type") == "video" and attached_picture(s):
        out["attachedPic"] = True
    for raw, key in (("lyrics", "lyrics"), ("captions", "captions"), ("descriptions", "descriptions")):
        if d.get(raw):
            out[key] = True
    return out


# The words a title says a track is a commentary with, and those that take them back: one of them
# right after a negation, or past an article or a possessive alone ("No commentary", "without the
# director's commentary", "ohne Kommentar", "keine Kommentare", "sans commentaire", "sin comentarios",
# "senza commento", "zonder commentaar", "non-commentary"), or a word that says it itself
# ("Kommentarlos", "kommentarfrei", "commentary-free"). A negation of anything else leaves the
# commentary one: "No-spoiler commentary", "Sin City commentary", "Without Remorse - Commentary".
COMMENTARY_WORDS = r"commentary|kommentar|commentaire|comentario|commento|commentaar"
_ARTICLE_OR_POSSESSIVE = (r"(?:the|any|a|an|audio|director(?:'|’)?s|des|del|di|van|de|der|die|das|le|la|el)"
               r"[\s\-]+")
NO_COMMENTARY_RE = re.compile(
    r"\b(?:no|without|w/o|ohne|keine?[nrs]?|sans|sin|senza|zonder|geen)[\s\-:]+(?:" + _ARTICLE_OR_POSSESSIVE + r"){0,3}"
    r"(?:" + COMMENTARY_WORDS + r"|comments?)|\bnon[\s\-]?(?:" + COMMENTARY_WORDS + r")"
    r"|kommentar[\s\-]?(?:los|frei)|commentary[\s\-]?free", re.I)


def says_commentary(title):
    """Whether a title says its track is a commentary: one of COMMENTARY_WORDS that no negation
    takes back (NO_COMMENTARY_RE)."""
    return bool(re.search(COMMENTARY_WORDS, NO_COMMENTARY_RE.sub(" ", title or ""), re.I))


def subtitle_purpose(s):
    d = s.get("disposition") or {}
    t = ((s.get("tags") or {}).get("title") or "").lower()
    if d.get("forced"):
        return "forced", "disposition"
    if d.get("hearing_impaired") or d.get("captions"):
        return "sdh", "disposition"
    if d.get("comment"):
        return "commentary", "disposition"
    if d.get("lyrics"):
        return "lyrics", "disposition"
    if re.search(r"\bforced\b", t) and not re.search(r"\b(non|not|no|un)[- ]?forced\b", t):
        return "forced", "title"
    if re.search(r"\bsigns?\b.{0,12}\bsongs?\b|\bsigns only\b", t):
        return "signs-songs", "title"
    if re.search(r"\bsdh\b|\bcc\b|hearing|closed caption", t):
        return "sdh", "title"
    if says_commentary(t):
        return "commentary", "title"
    if re.search(r"\blyrics\b|karaoke", t):
        return "lyrics", "title"
    return "dialogue", "assumed"


def audio_purpose(s):
    d = s.get("disposition") or {}
    t = ((s.get("tags") or {}).get("title") or "").lower()
    if d.get("comment"):
        return "commentary", "disposition"
    if d.get("visual_impaired") or d.get("descriptions"):
        return "description", "disposition"
    if says_commentary(t):
        return "commentary", "title"
    if re.search(r"audio description|descriptive (video|audio)|audiodeskription|audiodescription", t):
        return "description", "title"
    return "main", "assumed"


def hdr_info(s):
    trc = s.get("color_transfer")
    side = s.get("side_data_list") or []
    dovi = next((x for x in side if "DOVI" in (x.get("side_data_type") or "")), None)
    mastering = next((x for x in side if "Mastering display" in (x.get("side_data_type") or "")), None)
    cll = next((x for x in side if "Content light" in (x.get("side_data_type") or "")), None)
    fmt = "dolby-vision" if dolby_vision(s) else "hdr10plus" if trc == "smpte2084" and probe_hdr10plus(s) \
        else "hdr10" if trc == "smpte2084" else "hlg" if trc == "arib-std-b67" else "sdr"
    out = {"format": fmt, "masteringDisplay": None, "contentLightLevel": None, "dolbyVision": None}
    if mastering:
        out["masteringDisplay"] = {k: v for k, v in mastering.items() if k != "side_data_type"}
    if cll:
        out["contentLightLevel"] = {k: v for k, v in cll.items() if k != "side_data_type"}
    if dovi:
        out["dolbyVision"] = {"profile": num(dovi.get("dv_profile")) or 0, "level": num(dovi.get("dv_level")) or 0,
                              "rpuPresent": bool(dovi.get("rpu_present_flag")),
                              "elPresent": bool(dovi.get("el_present_flag")),
                              "blPresent": bool(dovi.get("bl_present_flag")),
                              "blCompatibilityId": num(dovi.get("dv_bl_signal_compatibility_id")) or 0}
    return out


def font_signature(head):
    """The font format a file's first bytes say it is (FONT_SIGNATURES), or None."""
    return FONT_SIGNATURES.get(bytes(head or b"")[:4])


def attachment_role(mime, filename, head=None):
    """What an attachment is: a font by a MIME type that names one or a font's file name (FONT_MIME_RE,
    FONT_FILE_RE); a cover by a picture's MIME type; else, where its first bytes were read (head), a font
    when they are a font's signature; else other. A source counts a font as a font, and a package carries
    every one it counts, so none leaves with its original unnoticed."""
    if font_named(mime, filename):
        return "font"
    if mime and str(mime).strip().lower().startswith("image/"):
        return "cover"
    return "font" if font_signature(head) else "other"


def attachment_heads(path, probe):
    """The first bytes (HEAD_BYTES) of each attachment of the file at path that its probe gives no role
    by itself — no font's MIME type or name, no picture's MIME type (attachment_role) —, by its stream
    index: what tells a font by its signature. ffmpeg hands each to a pipe, read no further than that and
    closed; an attachment ffmpeg can't read, or a file without ffmpeg, gives none. Nothing is written. An
    ffmpeg that gives no bytes within HEAD_TIMEOUT seconds is killed, and AttachmentTimeout raised: what
    the attachment is can't be told."""
    out = {}
    if not shutil.which("ffmpeg"):
        return out
    for s in (probe or {}).get("streams") or []:
        tags = s.get("tags") or {}
        index = s.get("index")
        if s.get("codec_type") != "attachment" or not isinstance(index, int) or s.get("extradata_size") == 0 \
                or attachment_role(tags.get("mimetype"), tags.get("filename")) != "other":
            continue
        expired = threading.Event()
        try:
            p = subprocess.Popen(["ffmpeg", "-nostdin", "-v", "quiet", "-y", f"-dump_attachment:{index}", "pipe:1",
                                  "-i", path, "-map", f"0:{index}", "-c", "copy", "-t", "0", "-f", "null", "-"],
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            timer = threading.Timer(HEAD_TIMEOUT, lambda p=p: (expired.set(), p.kill()))
            timer.start()
            try:
                head = p.stdout.read(HEAD_BYTES)
            finally:
                timer.cancel()
                p.stdout.close()
                p.kill()
                p.wait(timeout=60)
        except (OSError, subprocess.SubprocessError):
            continue
        if expired.is_set() and len(head) < HEAD_BYTES:
            raise AttachmentTimeout(f"ffmpeg gave no first bytes of attachment {index} of {path} within "
                                    f"{HEAD_TIMEOUT} s")
        if head:
            out[index] = head
    return out


def picture_stream(probe):
    """The stream of a probe whose closed captions are read (caption_windows, caption_signature): its film, the
    one video stream that is no cover by the closed lists' rule (film_of, the plan's picture), wherever a cover
    lies; None where there is none, two streams could each be it, or it has no index."""
    film = film_of(probe)
    return film if film is not None and isinstance(film.get("index"), int) else None


def seconds(v):
    """A time ffprobe gives ('12.345000'), as seconds, or None."""
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def caption_window(at, frames, where, code=0, lands=None):
    """One window of a picture as a record keeps it, {at, start, end, frames, captions}, from the frames
    ffprobe decoded of it (-show_frames, best_effort_timestamp_time or pts_time, duration_time and the
    side data): at, the fraction of the picture's span it is at (0 to 1, CAPTION_WINDOWS); start and end, the
    presentation seconds its frames cover, the first one's time to the last one's end, rounded to the
    millisecond; frames, how many were decoded; captions, whether one exports A53 captions; and, where
    ffprobe gave each frame's interlaced_frame and repeat_pict, how many were interlaced
    (interlacedFrames) and how many repeat a field (repeatFrames). A window that decoded none could not
    be read: it covers its place, where (seconds), alone, and its captions false says nothing — no frames: it
    failed, never one without them, and a picture with such a window and none that shows captions does not
    know its captions (source_essence). So does one a frame of which has no time to place it by, one whose
    ffprobe exited with an error (code not 0), and,
    where lands is given, one whose first frame lands says is not at its place (window_lands): it landed
    elsewhere than it aimed."""
    spans = []
    for f in frames:
        t = seconds(f.get("best_effort_timestamp_time")) if f.get("best_effort_timestamp_time") not in (None, "N/A") \
            else seconds(f.get("pts_time"))
        if t is not None:
            spans.append((t, t + (seconds(f.get("duration_time")) or 0.0)))
    first = min((a for a, _ in spans), default=None)
    if not frames or not spans or len(spans) < len(frames) or code != 0 or lands is not None and not lands(first):
        point = round(float(where or 0.0), 3)
        return {"at": at, "start": point, "end": point, "frames": 0, "captions": False}
    out = {"at": at, "start": round(min(a for a, _ in spans), 3), "end": round(max(b for _, b in spans), 3),
           "frames": len(frames),
           "captions": any(x.get("side_data_type") == CAPTION_SIDE_DATA for f in frames for x in f.get("side_data_list") or [])}
    if all("interlaced_frame" in f for f in frames):
        out["interlacedFrames"] = sum(1 for f in frames if num(f.get("interlaced_frame")))
    if all("repeat_pict" in f for f in frames):
        out["repeatFrames"] = sum(1 for f in frames if (num(f.get("repeat_pict")) or 0) > 0)
    return out


def record_duration_ms(probe):
    """The container.durationMs the record of a probe keeps (probed), or None where its format gives no length."""
    duration = seconds(((probe or {}).get("format") or {}).get("duration"))
    return int(duration * 1000) if duration else None


def picture_span(path, probe, picture):
    """The presentation span of the stream picture (a probe's stream) of the file at path as the plan places
    its windows (plan_of, as the gate knows it without reading): (start, end) in seconds, the stream's start_time
    (the file's where it gives none) to that plus its duration - where it gives none, the record's
    container.durationMs (record_duration_ms), and the format's duration only where the record gives none.
    None without a start, a length or a frame rate."""
    plan = plan_of(probe, record_duration_ms(probe))
    return None if plan is None else (plan["start"], plan["end"])


def picture_end(path, picture, past):
    """The end of the last video packet of the stream picture (a probe's stream) of the open file path (Opened), read from
    the last keyframe a seek to past (seconds, beyond the end the plan gives) lands on, no frame decoded, in
    seconds; None where that read fails or does not reach the file's end. An ffprobe that answers nothing
    within CAPTION_TIMEOUT raises CaptionsTimeout."""
    try:
        p = bounded_probe(["-select_streams", str(picture["index"]), "-read_intervals", f"{past:.3f}%+#{SPAN_PACKETS}",
                           "-show_entries", "packet=pts_time,duration_time", "-of", "json"], path)
        packets = json.loads(p.stdout or b"{}").get("packets") or []
    except subprocess.TimeoutExpired:
        raise CaptionsTimeout(f"ffprobe gave nothing of the end of stream {picture['index']} of {path} within "
                              f"{CAPTION_TIMEOUT} s")
    except (OSError, subprocess.SubprocessError, ValueError, AttributeError):
        return None
    ends = [t + (seconds(x.get("duration_time")) or 0.0) for x in packets if isinstance(x, dict)
            and (t := seconds(x.get("pts_time"))) is not None]
    if p.returncode != 0 or not ends or len(packets) >= SPAN_PACKETS:
        return None
    return round(max(ends), 3)


def picture_keys(path, picture, step):
    """What the first CAPTION_GOP_PACKETS packets of the stream picture of the open file path (Opened), none decoded, listed in
    decode order with their times and flags, say of its keyframes: (gop, leading). gop, the longest run between two
    keyframes among them at the frame step step, in seconds: 0 where they list fewer than two keyframes, or the
    listing fails. leading, the stream's own leading pictures (the plan's wholeComplete): the packets before its
    first keyframe and the first gop's packets timed before that keyframe; None where no keyframe is listed, its
    time is not, or they are more than wholeLeadingMax."""
    try:
        p = bounded_probe(["-select_streams", str(picture["index"]), "-read_intervals", f"%+#{CAPTION_GOP_PACKETS}",
                           "-show_entries", "packet=pts_time,flags", "-of", "json"], path)
        packets = json.loads(p.stdout or b"{}").get("packets") or []
    except subprocess.TimeoutExpired:
        raise CaptionsTimeout(f"ffprobe gave nothing of the keyframes of stream {picture['index']} of {path} "
                              f"within {CAPTION_TIMEOUT} s")
    except (OSError, subprocess.SubprocessError, ValueError, AttributeError):
        return 0.0, None
    listed = [(seconds(x.get("pts_time")), str(x.get("flags") or "").startswith("K"))
              for x in packets[:CAPTION_GOP_PACKETS] if isinstance(x, dict)]
    keys = [i for i, (_, key) in enumerate(listed) if key]
    gop = round(max((b - a for a, b in zip(keys, keys[1:])), default=0) * step, 3)
    if not keys or listed[keys[0]][0] is None:
        return gop, None
    first, at = keys[0], listed[keys[0]][0]
    end = keys[1] if len(keys) > 1 else len(listed)
    leading = first + sum(1 for t, _ in listed[first + 1:end] if t is not None and t < at)
    return gop, leading if leading <= CAPTION_PLAN["wholeLeadingMax"] else None


def read_bounds(bounds=None):
    """Set the bounds of the plan (CAPTION_BOUNDS; a scan's its own, bounds) on a read's ffprobe before it runs: its address space and its
    CPU time, where the platform takes them (its thread count is ffprobe's -threads). A bound that is hit ends the
    read with an error: the window failed, not known. Each bound is set on its own: a platform that does not
    take one (macOS refuses an address space) still gets the other."""
    try:
        import resource
    except ImportError:
        return
    bounds = bounds or CAPTION_BOUNDS
    for limit, value in ((resource.RLIMIT_AS, bounds["addressSpaceMiB"] << 20),
                         (resource.RLIMIT_CPU, bounds["cpuS"])):
        try:
            resource.setrlimit(limit, (value, value))
        except (ValueError, OSError):
            pass


class Opened:
    """The file a caption read is made of: open once (open_original), and given to every ffprobe as that open file,
    never by its path, which only names it in what is raised (str). form: ffprobe's -f, the container the probe found,
    where the closed lists have it."""

    def __init__(self, path, file, container):
        self.path, self.file, self.container = path, file, container
        self.form = ["-f", container.split(",")[0]] if container in CONTAINERS else []

    def __str__(self):
        return str(self.path)


def bounded_probe(args, opened):
    """ffprobe of an open file (Opened) with args, under the plan's bounds and CAPTION_TIMEOUT (raising
    subprocess.TimeoutExpired)."""
    fd = opened.file.fileno()
    opened.file.seek(0)  # /dev/fd may share the place the file is read at
    return subprocess.run(["ffprobe", "-v", "error", "-threads", str(CAPTION_BOUNDS["threads"]), *opened.form, *args,
                           f"/dev/fd/{fd}"],
                          stdin=subprocess.DEVNULL, capture_output=True, timeout=CAPTION_TIMEOUT, pass_fds=(fd,),
                          preexec_fn=read_bounds if os.name == "posix" else None)


FRAME_ENTRIES = ("frame=best_effort_timestamp_time,pts_time,duration_time,interlaced_frame,repeat_pict:"
                 "frame_side_data=side_data_type")


LIGHT_ENTRIES = "frame=color_primaries,color_transfer,color_space:frame_side_data=side_data_type"


def first_frame(opened, v):
    """What the first decoded frame of the picture v of an open file (Opened) says of its light, as a scan keeps it (firstFrame), and what
    was read for it: (said, [(asked, packets)]). said is {primaries, transfer, matrix, sideData}, its colours by ffprobe's names, null each where it says none, and the types of its side
    data. It is the stream's own word: a container may say another, and a probe may give the container's. It is of the first packets
    (the plan's scan, firstFrame), of more of them where those give no frame, as where the picture's first keyframe comes late; None where
    none does. packets are those the read of asked of them got, each (its size, its place in the file). ffprobe takes an error of
    the disk for the end of the file, and says nothing of either: who asks holds them to those the file has (packets_again). None
    where a read failed."""
    reads = []
    for asked in CAPTION_SCAN["firstFrame"]:
        try:
            p = bounded_probe(["-select_streams", str(v["index"]), "-read_intervals", f"%+#{asked}", "-show_packets", "-show_frames", "-show_entries",
                               f"packet=size,pos:{LIGHT_ENTRIES}", "-of", "json"], opened)
            got = [x for x in json.loads(p.stdout).get("packets_and_frames") or [] if isinstance(x, dict)]
            reads.append((asked, [(int(x["size"]), str(x.get("pos"))) for x in got if x.get("type") == "packet"]))
        except (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError, AttributeError):
            return None
        if p.returncode != 0:
            return None
        frame = next((x for x in got if x.get("type") == "frame"), None)
        if frame is not None:
            said = [str(gate_dict(x).get("side_data_type") or "") for x in gate_list(frame.get("side_data_list"))]
            return {"primaries": frame.get("color_primaries"), "transfer": frame.get("color_transfer"), "matrix": frame.get("color_space"), "sideData": list(dict.fromkeys(said))}, reads
    return None, reads


def lines_least(st, container):
    """How many bytes a packet of the subtitle stream st of a probe has at least that holds a line or a picture, or None where its packets don't
    tell how many there are. A Matroska file and an MP4 keep one of them in a packet: an ASS line, a line of SubRip, a picture of a disc and
    what clears it, each of which a package's file has as one too. An MP4's text fills the time between two lines with samples of two bytes that
    say that there is none. A transport stream has a packet for a part of a picture, and teletext its pages over and over."""
    if container not in CONTAINERS[:2] or st.get("codec_name") == "dvb_teletext":
        return None
    return 3 if st.get("codec_name") == "mov_text" else 1


def packet_at(pts, dts):
    """When a packet is, in seconds on the file's own timeline, to a thousandth, as every release of ffprobe says it: its presentation time, or its
    decoding time where the container keeps no other (an AVI). None where neither is told."""
    at = seconds(pts) if seconds(pts) is not None else seconds(dts)
    return None if at is None else round(at, 3)


def priming_of(samples, unit):
    """How long the samples are that a codec put in front of a sound, in seconds, to a thousandth: samples as its file states them, each unit
    ("n/d") of a second long. Every release of ffprobe says them alike in one place only: a Matroska file's in the stream's initial_padding, in
    samples of its sample_rate; an MP4's, by its edit list, in the first packet's skip_samples, which count in the track's own timescale, the stream's
    time_base - HE-AAC's may be half its sample_rate. A container that has no word for them states none, 0. A release may leave them out of the time a
    sound starts at or not, so they are kept beside the time of its first packet. None where they aren't told, or how long one is."""
    samples, m = gate_digits(samples), re.fullmatch(r"([0-9]{1,12})/([0-9]{1,12})", unit) if isinstance(unit, str) else None
    n, d = map(int, m.groups()) if m else (0, 0)
    return 0.0 if samples == 0 else round(samples * n / d, 3) if samples and n and d else None


def first_shown(opened, v, sounds):
    """When the picture v and each of the sounds of an open MP4 (Opened) start, {index: (when, in seconds, None where it isn't told; how long the
    samples are that the edit list hides at the start of a sound (priming_of), 0 of a picture)}, as its edit lists have them: they hide a sound's first
    samples and a picture's first frames, and put a track off. The listing of
    every packet passes over them, so the first packets of each are read here by themselves, no more than the plan's firstFrame. Of
    pictures the edit list hides the first one behind them is meant, in the order they are shown, where as many as wholeLeadingMax are seen behind it, or
    all there are. None where a read failed."""
    out = {}
    for st in (v, *sounds):
        for asked in (1,) if st is not v else CAPTION_SCAN["firstFrame"]:
            try:
                p = bounded_probe(["-select_streams", str(st["index"]), "-read_intervals", f"%+#{asked}", "-show_entries",
                                   "packet=pts_time,dts_time,flags:packet_side_data=skip_samples", "-of", "json"], opened)
                got = [x for x in json.loads(p.stdout).get("packets") or [] if isinstance(x, dict)]
            except (OSError, subprocess.SubprocessError, ValueError, AttributeError):
                return None
            if p.returncode != 0:
                return None
            if st is not v:
                first = got[0] if got else {}
                skips = [x["skip_samples"] for x in gate_list(first.get("side_data_list")) if "skip_samples" in gate_dict(x)] or [0]
                out[st["index"]] = packet_at(first.get("pts_time"), first.get("dts_time")), priming_of(skips[0], st.get("time_base")) if got else None
                break
            flags = [str(x.get("flags") or "") for x in got]
            key = next((n for n, x in enumerate(flags) if x.startswith("K")), len(got))
            seen = [n for n in range(key, len(got)) if "D" not in flags[n]]
            # behind pictures the edit list hides one that is shown earlier may follow, so many are looked at, or all there are
            if not seen or seen[0] != key and seen[0] + CAPTION_PLAN["wholeLeadingMax"] >= len(got) == asked:
                out[v["index"]] = None, 0.0
                continue
            times = [packet_at(got[n].get("pts_time"), got[n].get("dts_time")) for n in seen]
            out[v["index"]] = None if None in times else times[0] if seen[0] == key else min(times), 0.0
            break
    return out


def packets_again(opened, v, reads, until, subtitles=(), sounds=()):
    """Every packet of the picture v of an open file (Opened) as a second reader sees them, none decoded, in a read of the file of its
    own: (how many, their bytes, whether reads, those of the first frame (first_frame), were whole: each got as many packets as it asked
    for, or all there are, and every one of them is one of these, of its size and at its place), (the last place one is listed at, None
    where none is; the bytes of the packets from that one on), and of the subtitle streams of its probe, subtitles, in the same read,
    [{index, events}]: how many packets of each hold a line or a picture (lines_least), None where they don't tell it; and, in the same
    read too, when the picture and each of the sounds of its probe start, [{index, at, priming}] in seconds, at (packet_at) None where no packet tells it: the picture
    at its first keyframe, as no decoder gives what lies before it, and a sound at its first packet, with how long the samples are its codec put in front,
    which at doesn't count (priming_of; None where they aren't told, 0 of the picture). A probe reads the first few MB alone, and where a
    stream's first packet lies behind them it may give it the start of another. None where the read failed. An MP4's edit list hides none
    of them, as in the scan, so its starts are read apart (first_shown). It runs under the scan's bounds, to until at most; past one it raises CaptionsTimeout."""
    fd, bounds = opened.file.fileno(), CAPTION_SCAN["bounds"]
    least = {x["index"]: lines_least(x, opened.container) for x in subtitles}
    events = {i: 0 for i, n in least.items() if n is not None}
    edited = opened.container == CHAPTER_CONTAINER
    starts = first_shown(opened, v, sounds) if edited else {v["index"]: (None, 0.0), **{x["index"]: (None, priming_of(
        x.get("initial_padding") if opened.container == CONTAINERS[0] else 0, f"1/{x.get('sample_rate')}")) for x in sounds}}
    if starts is None:
        return None
    of, waits = {x["index"]: x for x in sounds}, set() if edited else set(starts)
    of_all = bool(events) or bool(of) and not edited
    packet = re.compile((rb"([0-9]+)," if of_all else rb"()") + (rb"()()" if edited else rb"(-?[0-9.]+|N/A),(-?[0-9.]+|N/A),")
                        + rb"([0-9]+),([0-9]+|N/A)" + (rb"\b()" if edited else rb",([A-Za-z_]*)"))
    opened.file.seek(0)  # /dev/fd may share the place the file is read at
    try:
        p = subprocess.Popen(["ffprobe", "-v", "error", "-threads", str(bounds["threads"]), *(["-ignore_editlist", "1"] if opened.form[1:] == ["mov"] else []), *opened.form,
                              *([] if of_all else ["-select_streams", str(v["index"])]), "-show_entries",
                              f"packet={'stream_index,' if of_all else ''}" + ("size,pos" if edited else "pts_time,dts_time,size,pos,flags"),
                              "-of", "csv=p=0", f"/dev/fd/{fd}"],
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, pass_fds=(fd,),
                             preexec_fn=lambda: read_bounds(bounds))
    except (OSError, subprocess.SubprocessError):
        return None
    moved, sound, packets, total, place, since = threading.Event(), True, 0, 0, None, 0
    missing = {x for _, got in reads for x in got}
    stalled = watched(p, moved, until)
    with p.stdout:
        for line in p.stdout:
            moved.set()
            m = packet.match(line)
            if m is None:
                sound = sound and not line.strip()
                continue
            stream, pts, dts, size, at, flags = m.groups()
            stream, size = int(stream) if of_all else v["index"], int(size)
            if stream in waits and (stream in of or flags.startswith(b"K")):
                waits.discard(stream)
                starts[stream] = packet_at(pts.decode("ascii"), dts.decode("ascii")), starts[stream][1]
            if stream != v["index"]:
                if stream in events:
                    events[stream] += size >= least[stream]
                continue
            packets, total, since = packets + 1, total + size, since + size
            if at != b"N/A" and (place is None or int(at) > place):
                place, since = int(at), size
            if missing:
                missing.discard((size, "None" if at == b"N/A" else at.decode("ascii")))
    code = p.wait(timeout=60)
    moved.set()
    if stalled.is_set():
        raise CaptionsTimeout(f"ffprobe listed no packet of stream {v['index']} of {opened} for {bounds['stallS']} s, "
                              f"or was not done after {bounds['timeoutS']} s")
    if code != 0 or not sound:
        return None
    return (packets, total, not missing and all(len(got) == min(asked, packets) for asked, got in reads)), (place, since), [
        {"index": i, "events": events.get(i)} for i in least], [{"index": i, "at": at, "priming": before} for i, (at, before) in starts.items()]


def watched(p, moved, until):
    """Kills the process p of a scan where moved is not set for the plan's stallS seconds, or at until, a time of time.monotonic(): the
    event that says it did."""
    stalled = threading.Event()

    def watch():
        while p.poll() is None:
            left = until - time.monotonic()
            if left <= 0 or not moved.wait(min(CAPTION_SCAN["bounds"]["stallS"], left)):
                stalled.set()
                p.kill()
                return
            moved.clear()

    threading.Thread(target=watch, daemon=True).start()
    return stalled


def frames_of(p):
    """The frames an ffprobe run gave, [] of one that gave none or garbage."""
    try:
        return [f for f in json.loads(p.stdout or b"{}").get("frames") or [] if isinstance(f, dict)]
    except ValueError:
        return []


def keyframe_before(path, picture, first, place):
    """Whether the packets of the stream picture of the open file path (Opened) from a window's first frame (first, seconds)
    to its place, none decoded, show that frame's keyframe as the last one before its place: a keyframe where
    its frames begin (up to KEY_LEAD seconds after its first frame, past an open group's leading pictures), none
    between it and the place, and the packets reaching the place within KEY_LEAD. False where the listing fails.
    An ffprobe that answers nothing within CAPTION_TIMEOUT raises CaptionsTimeout."""
    try:
        p = bounded_probe(["-select_streams", str(picture["index"]), "-read_intervals", f"{first:.3f}%{place:.3f}",
                           "-show_entries", "packet=pts_time,flags", "-of", "json"], path)
        packets = json.loads(p.stdout or b"{}").get("packets") or []
    except subprocess.TimeoutExpired:
        raise CaptionsTimeout(f"ffprobe gave nothing of the keyframes of stream {picture['index']} of {path} "
                              f"before {place:.3f} s within {CAPTION_TIMEOUT} s")
    except (OSError, subprocess.SubprocessError, ValueError, AttributeError):
        return False
    listed = [(t, str(x.get("flags") or "").startswith("K")) for x in packets if isinstance(x, dict)
              and (t := seconds(x.get("pts_time"))) is not None]
    keys = sorted(t for t, key in listed if key)
    own = next((t for t in keys if t >= first - 1e-3), None)  # none of an empty listing
    if p.returncode != 0 or own is None or own > first + KEY_LEAD or max(t for t, _ in listed) < place - KEY_LEAD:
        return False
    return not any(own + 1e-3 < t <= place + 1e-3 for t in keys)


def ffprobe_release():
    """The release of the ffprobe on PATH, as its -version line names it ("7.1.5"), or None where it gives none, asked
    under the plan's bounds as every read is. A read records it beside its windows (ffprobe)."""
    try:
        p = subprocess.run(["ffprobe", "-version"], stdin=subprocess.DEVNULL, capture_output=True, timeout=CAPTION_TIMEOUT,
                           preexec_fn=read_bounds if os.name == "posix" else None)
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.match(rb"ffprobe version (\S+)", p.stdout or b"")
    return m.group(1).decode("utf-8", "replace") if p.returncode == 0 and m else None


def caption_windows(path, probe):
    """The caption read of the picture of the file at path, by its stream index: {index: {windows, span, gop,
    ffprobe, sizeBytes, qh1}} - ffprobe the release of the ffprobe that read it (ffprobe_release), where it names one;
    sizeBytes and qh1 the file it read. The file is opened once, and every ffprobe reads that open file (Opened): its
    size and its qh1 are taken of it before the first read and again after the last (file_identity), and are left out
    where they are not the same, so that a file put at the path meanwhile is neither read nor named: a read that names
    no file tells the gate nothing (windows_tell) -
    for the stream its essence reads (picture_stream), read by the plan (CAPTION_PLAN) over the plan's span the
    gate knows without reading (plan_of: the probe's start_time, duration and frame rate; of a probe that states
    no rate there is no plan, and nothing is read): gop, the longest run
    between two keyframes of its first CAPTION_GOP_PACKETS packets, and its leading pictures (picture_keys);
    then, where two of the plan's places lie closer than a window reaches (plan_short), the whole picture, every
    packet counted and decoded, one window at 0 (whole, packets, leading); else one window (caption_window) at
    each place (plan_places), the
    CAPTION_PACKETS packets ffprobe decodes from the keyframe its seek to it lands on, at its place by the plan's
    slack (window_lands; where its first frame lies further before its place, up to 30 s, the packets listed
    from it showing no keyframe between - keyframe_before - say so: keyframeBefore). A window ffprobe fails on,
    exits with an error of, decodes no frame of or lands elsewhere for is kept as one that could not be read;
    one of fewer frames than CAPTION_MIN_FRAMES is kept as read, and tells nothing; a whole read that fails,
    or hits a bound, leaves the windows as they were read (of a short picture, a failed one at its start) -
    not known. span is what the read measured: the first frame of its start to the end of the picture's last
    video packet (picture_end), left out where either can't be read; a span that is not the plan's within the
    tolerance tells nothing (windows_tell_none). Every read runs under the plan's bounds (bounded_probe).
    Empty - nothing told - for a file without such a stream, without ffprobe, of no plan, or at a path that can't be
    read as a file (open_original). Nothing is
    written. An ffprobe that gives no answer within CAPTION_TIMEOUT seconds is killed, and CaptionsTimeout
    raised: what the picture carries can't be told."""
    v = picture_stream(probe)
    if v is None or not shutil.which("ffprobe"):
        return {}
    plan = plan_of(probe, record_duration_ms(probe))
    original = open_original(path) if plan is not None else None
    if original is None:
        return {}
    with original:
        before = file_identity(original)
        if before is None:
            return {}
        read = windows_open(Opened(path, original, (probe.get("format") or {}).get("format_name")), v, plan)
        if file_identity(original) == before:
            read.update(sizeBytes=before[2], qh1=before[4])
    return {v["index"]: read}


def windows_open(path, v, plan):
    """caption_windows() of the picture v of the open file path (Opened) by its plan, without the file it is of."""
    tolerance = caption_tolerance(plan)
    gop, leading = picture_keys(path, v, plan["step"])
    end = picture_end(path, v, plan["end"] + 60)

    def window(at, where):
        w = window_from(at, where, f"{where:.3f}%+#{CAPTION_PACKETS}")
        if w["frames"] < CAPTION_MIN_FRAMES and not w["captions"] and gop:
            # its seek landed between two keyframes, and a decoder gives nothing before the next (the plan's again)
            more = CAPTION_PACKETS + round(gop / plan["step"])
            again = window_from(at, where, f"{'' if at == 0 else format(where, '.3f')}%+#{more}")
            if again["frames"] > w["frames"]:
                return again
        return w

    def window_from(at, where, interval):
        try:
            p = bounded_probe(["-select_streams", str(v["index"]), "-read_intervals", interval,
                               "-show_frames", "-show_entries", FRAME_ENTRIES, "-of", "json"], path)
        except subprocess.TimeoutExpired:
            raise CaptionsTimeout(f"ffprobe gave nothing of the frames of stream {v['index']} of {path} from "
                                  f"{where:.3f} s within {CAPTION_TIMEOUT} s")
        except (OSError, subprocess.SubprocessError):
            return caption_window(at, [], where)
        w = caption_window(at, frames_of(p), where, p.returncode)
        if w["frames"] and not window_lands(w["start"], where, gop, plan):
            back = CAPTION_PLAN["placeSlack"]["backS"]
            if gop and where - back <= w["start"] <= where and keyframe_before(path, v, w["start"], where):
                w["keyframeBefore"] = True
            else:
                w = caption_window(at, [], where)
        return w

    def whole():
        try:
            counted = bounded_probe(["-select_streams", str(v["index"]), "-count_packets", "-show_entries",
                                     "stream=nb_read_packets", "-of", "json"], path)
            packets = int(((json.loads(counted.stdout or b"{}").get("streams") or [{}])[0]).get("nb_read_packets"))
            p = bounded_probe(["-select_streams", str(v["index"]), "-show_frames", "-show_entries", FRAME_ENTRIES,
                               "-of", "json"], path)
        except (subprocess.SubprocessError, OSError, ValueError, TypeError, IndexError, AttributeError):
            return None
        if counted.returncode != 0 or p.returncode != 0:
            return None
        w = caption_window(0.0, frames_of(p), plan["start"], p.returncode,
                           lambda first: abs(first - plan["start"]) <= tolerance)
        return [dict(w, whole=True, packets=packets, **({} if leading is None else {"leading": leading}))] \
            if w["frames"] else None

    if plan_short(plan, gop):
        out = whole() or [caption_window(0.0, [], plan["start"])]
    else:
        out = [window(at, where) for at, where in zip(CAPTION_WINDOWS, plan_places(plan))]
    read = {"windows": out, "gop": gop, **({"ffprobe": release} if (release := ffprobe_release()) else {})}
    if out[0]["frames"] and end is not None:
        read["span"] = {"start": out[0]["start"], "end": end}
    return read


def picture_windows(record):
    """The caption windows a source record's picture keeps (its first video stream that is no attached
    picture), or None where it keeps none."""
    picture = next((x for x in (record or {}).get("streams") or []
                    if x.get("type") == "video" and not (x.get("dispositions") or {}).get("attachedPic")), None)
    return caption_windows_of((picture or {}).get("captionWindows"))


def caption_signature(path, probe):
    """What a scan of the packets of the picture of the file at path (caption_scan) says of a caption signature, by
    its stream index: {index: True} where a packet carries one, {index: False} where it read them all and none does.
    Empty - nothing told - where it told neither. False alone is no proof the gate takes: the scan is
    (captionScan)."""
    return {i: s["captions"] for i, s in caption_scan(path, probe).items() if s["captions"] or s["complete"]}


def open_original(path):
    """The regular file at path, open for reading, or None where there is none that can be: no file, a name no file
    can have, a folder, a device, a pipe (never waited for)."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0))
    except (OSError, ValueError):  # ValueError: a name no file can have
        return None
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        return None
    return os.fdopen(fd, "rb", buffering=0)  # what is read again is read from the file, never from a buffer


def file_identity(f):
    """What says the open file f is the one it was, or None where it can't be read: its device, inode, size and time,
    its qh1 (qh1_of), and the time of its last change (ctime), each from the open file, never from its path. Whoever writes a file over in
    its place can set its time back, and its size and its two ends may be the same; its change time nobody sets. It moves with a new
    name, link, mode or owner too: such a file is read again, without need."""
    try:
        st = os.fstat(f.fileno())
        return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, qh1_of(f), st.st_ctime_ns
    except (OSError, ValueError):
        return None


def sha256_of(f, until=None, each=None):
    """The sha256:<hex> of every byte of the open file f, None where it can't be read; TimeoutError past until, a time
    of time.monotonic(). each is given every piece as it is read."""
    h = hashlib.sha256()
    try:
        f.seek(0)
        for chunk in iter(lambda: f.read(SIGNATURE_CHUNK), b""):
            if until is not None and time.monotonic() > until:
                raise TimeoutError
            h.update(chunk)
            if each:
                each(chunk)
    except TimeoutError:
        raise
    except (OSError, ValueError):
        return None
    return "sha256:" + h.hexdigest()


def still_the_file(f, sha256):
    """The check to make right before an original is deleted, on the file opened by its path (f): whether it is still the
    one whose contents its scan and its read-through read: every byte of it, read again, makes sha256. Always read: an
    inode, a size and a time are those of a file written over in its place whose time was set back, and a qh1, all the gate
    has, is of a file's two ends and its size alone. None of them sees a change between."""
    return isinstance(sha256, str) and sha256_of(f) == sha256


def links_in(folder):
    """The symbolic links of a version's folder, by path relative to it, sorted ('.' for the folder itself): one to a file or
    to a folder, whatever its name and wherever it leads. OSError where a folder can't be listed."""
    def fail(e):
        raise e
    top = os.path.normpath(folder)
    out = ["."] if os.path.islink(top) else []
    for base, dirs, files in os.walk(top, onerror=fail):
        out += [os.path.relpath(p, top) for p in (os.path.join(base, n) for n in dirs + files) if os.path.islink(p)]
    return sorted(out)


def of_package(original, folder, kept):
    """The path, relative to a version's folder, by which the file original (its os.stat) lies there, or None. An original the version
    keeps there itself doesn't count: it lies at the top, by a name of kept (its originalFiles) that is no record's. OSError where a
    folder can't be listed."""
    def fail(e):
        raise e
    for base, dirs, files in os.walk(folder, onerror=fail):
        for n in files:
            its_own = os.path.samefile(base, folder) and n in kept and n not in ("package.json", "version.json", ".complete", SUMS)
            if not its_own and os.path.samestat(os.lstat(os.path.join(base, n)), original):
                return os.path.relpath(os.path.join(base, n), folder)
    return None


NO_BYTES = hashlib.sha256(b"").hexdigest()


def movie_part(path, *kinds):
    """Whether the file at path is boxes of an MP4 from its first byte to its last, of each of kinds one at least that is not
    empty: a segment of a rendition (moof, mdat) or its init (moov) is, and one that was cut short is not."""
    with open(path, "rb", buffering=0) as f:
        size, end, found = os.fstat(f.fileno()).st_size, 0, set()
        for kind, at, head, length in boxes(f, 0, size):
            end = at + length
            found |= {kind} if length > head else set()
        return end == size and found >= set(kinds)


# The lines of a media playlist that name no file and leave none out: what the packager's muxer writes, and what says nothing of
# the files. No other stands in a whole one: a range of bytes, a segment that is missing or skipped, a key, a list of key frames
# or of renditions, a sequence that began before.
PLAYLIST_LINE = re.compile(r"#(?!EXT).*|#EXT-X-(VERSION|TARGETDURATION|PLAYLIST-TYPE):.*|#EXT-X-(DISCONTINUITY|INDEPENDENT-SEGMENTS|MEDIA-SEQUENCE:0)")


def playlist_short(lasts, ends):
    """Whether a playlist whose segments' durations are lasts, in seconds, is shorter than its rendition's record says it is
    (durationMs, ends), or that says no length above 0. Each duration is written to the millisecond, so each may be half of one off,
    and all of them together the plan's endTolerance (0.5 s)."""
    total = 0.0
    for x in lasts:  # one by one: sum() rounds otherwise from Python 3.12 on
        total += x
    ends = gate_number(ends)
    return ends is None or ends <= 0 or total + CAPTION_PLAN["endTolerance"]["s"] + 0.0005 * len(lasts) < ends / 1000


def playlist_lacks(folder, path, listed, segments=None, ends=None):
    """Why the media playlist of a rendition's folder (path, relative to the version's folder) is not that of a whole one, or
    None. Its name is playlist.m3u8. It begins (EXTM3U) and ends (EXT-X-ENDLIST), and holds between them segments, a duration above 0
    before each (EXTINF), their inits (EXT-X-MAP, of a URI alone) and lines that say nothing of either (PLAYLIST_LINE). It names no
    segment twice, and every file it names lies in its own folder, not deeper, and is listed with bytes. Of a picture or a sound
    segments is how many the record says there are: as many it names, and an init before the first, each a part of a movie to its
    last byte (movie_part). ends is the length the record says it has (durationMs): the durations come to it (playlist_short)."""
    name = f"{path}/playlist.m3u8"
    if listed.get(name) in (None, NO_BYTES):
        return "has no playlist.m3u8 its checksums list"
    with open(os.path.join(folder, name), encoding="utf-8", newline="") as f:
        lines = [x for x in (raw.strip(" \t\r") for raw in f.read().split("\n")) if x]
    if not lines or lines[0] != "#EXTM3U" or lines[-1] != "#EXT-X-ENDLIST":
        return "has a playlist without a beginning or an end"
    parts, inits, durations, order = [], [], [], ""
    for x in lines[1:-1]:
        init, lasts = re.fullmatch(r'#EXT-X-MAP:URI="([^"]*)"', x), re.fullmatch(r"#EXTINF:([0-9]+(\.[0-9]+)?)(,.*)?", x)
        if x[0] != "#":
            parts.append(x)
            order += "s"
        elif init:
            inits.append(init.group(1))
            order += "i"
        elif lasts and 0 < float(lasts.group(1)) < float("inf"):  # of 400 digits it is infinite
            durations.append(float(lasts.group(1)))
            order += "d"
        elif not PLAYLIST_LINE.fullmatch(x):
            return f"has a playlist with the line {x[:80]!r}, which no whole one has"
    if not parts or len(set(parts)) != len(parts) or order.replace("i", "") != "ds" * len(parts):
        return f"has a playlist of {len(parts)} segments, {len(set(parts))} of them others, without a duration before each"
    for uri in [*parts, *inits]:
        if not re.fullmatch(r"[^/\\:?#%]+", uri) or listed.get(f"{path}/{uri}") in (None, NO_BYTES):
            return f"has a playlist that names {uri!r}, which is no file of it its checksums list, or an empty one"
    if segments is None:
        return None
    if len(parts) != segments or order[0] != "i":
        return f"has a playlist of {len(parts)} segments, {len(inits)} inits among them, and its record says {segments!r}"
    if playlist_short(durations, ends):
        return f"lasts {sum(durations):.3f} s by its playlist, and its record says {ends!r} ms"
    for uri, kinds in [*((x, (b"moov",)) for x in inits), *((x, (b"moof", b"mdat")) for x in parts)]:
        if not movie_part(os.path.join(folder, path, uri), *kinds):
            return f"has {uri!r}, which is no whole part of a movie"
    return None


def files_lacking(package, listed, folder):
    """What a package record names that the checksums beside it (listed: {path: hex sha256}, read_sums) don't hold, [why]:
    checksums that list what there is close a chain round a package without its sound as well. folder is where they lie.

    The folder of each rendition (dir) holds a playlist and all it names, as many segments as the rendition says it has, at
    least one, as long together as it says it is (durationMs), and their init (playlist_lacks); a subtitle's file is listed, of vobsub the .sub
    beside its .idx too, and so are its script (styled), its own rendition (hls), every font, the master playlist, the
    trickplay's thumbnails and each trailer's manifest. A file of no bytes is none, but a subtitle's: a stream without a
    cue makes one. No two of them are one folder or one file: what one of them has would be said of both. A part of the record that can't be read is lacking."""
    out, taken = [], set()

    def rows(of, key, what):
        value = of.get(key)
        if value is None:
            return []
        if not isinstance(value, list) or not all(isinstance(x, dict) for x in value):
            out.append(f"{what} of package.json can't be read")
            return []
        return value

    def need(what, path, empty=False):
        if not isinstance(path, str) or path not in listed or listed[path] == NO_BYTES and not empty:
            out.append(f"{what}, {path!r}, is no file its checksums list, or an empty one")
        elif path in taken:
            out.append(f"{what}, {path!r}, is another's too")
        else:
            taken.add(path)

    def need_folder(what, path, segments=None, ends=None):
        why = playlist_lacks(folder, path, listed, segments, ends) if isinstance(path, str) and path else "is none"
        if why:
            out.append(f"{what}, {path!r}, {why}")
        elif path in taken:
            out.append(f"{what}, {path!r}, is another's too")
        else:
            taken.add(path)

    package = gate_dict(package)
    ren = package.get("renditions")
    if not isinstance(ren, dict) or not ren.get("video"):
        out.append("package.json names no video rendition")
    for kind in ("video", "audio", "audioSurround"):
        for n, x in enumerate(rows(gate_dict(ren), kind, f"renditions.{kind}")):
            need_folder(f"the folder of renditions.{kind}[{n}]", x.get("dir"), x.get("segments") if gate_count(x.get("segments")) else 0, x.get("durationMs"))
    for n, x in enumerate(rows(package, "subtitles", "subtitles")):
        path = x.get("path")
        need(f"the file of subtitles[{n}]", path, empty=True)
        if x.get("format") == "vobsub":
            need(f"the pictures of subtitles[{n}]", os.path.splitext(path)[0] + ".sub" if isinstance(path, str) else None, empty=True)
        if x.get("styled") is not None:
            need(f"the script of subtitles[{n}]", gate_dict(x["styled"]).get("path"))
        if x.get("hls") is not None:
            need_folder(f"the rendition of subtitles[{n}]", x["hls"])
    for n, x in enumerate(rows(package, "fonts", "fonts")):
        need(f"the file of fonts[{n}]", x.get("path"))
    for n, x in enumerate(rows(package, "trailers", "trailers")):
        need(f"the manifest of trailers[{n}]", x.get("manifestPath"))
    for key, inner, what in (("hls", "master", "the master playlist"), ("trickplay", "vttPath", "the thumbnails")):
        if package.get(key) is not None:
            need(what, gate_dict(package[key]).get(inner))
    return out


def deletion_problems(original, sha256, folder, package):
    """The one check whoever deletes an original makes right before it, after version_gate named nothing but what a person
    accepted: what is wrong now with the original's file and with the package that stands for it, on the disk. An empty
    list, and only that, lets it go. The gate itself reads no file, and what it went by may be hours old.

    original is the path of the file about to be deleted, sha256 what the scan and the read-through the gate went by say of
    it: it is read whole, always (still_the_file). folder is the folder of the version whose package stands for it, and package the
    package record the gate was asked with: the one there has to be the same, its chain whole, and every file it lists there
    with the bytes it was hashed with (chain_problems, full), none of its checksums pending. The checksums have to list what
    the record names (files_lacking), and nothing in the folder may be a symbolic link (links_in): the bytes behind one lie
    elsewhere, in the very original that goes perhaps, and are read as well as any today. It reads the original once,
    and every file its checksums list. An original the version keeps in this folder is none of them, and nothing is wrong with that: a
    version's checksums are of its record and its package. One they do list is held to them. Any other file of the folder is no
    original, whatever its bytes: one of the package's own is refused (of_package)."""
    out, itself = [], None
    f = open_original(original)
    if f is None:
        out.append("the original can't be opened as a file")
    else:
        with f:
            itself = os.fstat(f.fileno())
            if not still_the_file(f, sha256):
                out.append("the original is not the file its scan and its read-through read")
    try:
        out += [f"{rel} is a link: what it leads to is no part of the package" for rel in links_in(folder)]
        with open(os.path.join(folder, "version.json"), encoding="utf-8") as g:
            kept = json.load(g).get("originalFiles") or []
        where = of_package(itself, folder, kept) if itself else None
        if where:
            out.append(f"the file to delete is {where} of the version's own folder, and no original it keeps")
        listed = read_sums(os.path.join(folder, SUMS))[0]
        with open(os.path.join(folder, "package.json"), encoding="utf-8") as g:
            now = json.load(g)
        if not isinstance(package, dict) or not gate_same(now, package):
            out.append("package.json is not the package record the gate was asked with")
        if package_standing(now, sha_file(os.path.join(folder, "package.json")), sha_file(os.path.join(folder, "package.json")),
                            sha_file(os.path.join(folder, SUMS))):
            out.append("the package does not stand: it is not complete, or its checksums are pending or not the ones it names")
        out += chain_problems(folder, kept=[n for n in kept if n in listed], full=True)
        out += files_lacking(now, listed, folder)
    except (OSError, ValueError, AttributeError, TypeError) as e:
        out.append(f"the package can't be read: {type(e).__name__}")
    return out


def signature_of(text):
    """A signature of the plan's (scan.signatures: bytes in hex, .. for a byte of any value) as (its length in bytes,
    [(offset, bytes)]: its runs of fixed bytes, the longest first)."""
    runs, at = [], 0
    for part in re.findall(r"(?:\.\.)+|(?:[0-9a-f]{2})+", text):
        if part[0] != ".":
            runs.append((at // 2, bytes.fromhex(part)))
        at += len(part)
    return at // 2, sorted(runs, key=lambda r: -len(r[1]))


def signed(data, signature):
    """Whether data holds the signature (signature_of) whole."""
    length, ((offset, longest), *others) = signature
    i = data.find(longest)
    while i >= 0:
        start = i - offset
        if 0 <= start <= len(data) - length and all(data.startswith(run, start + at) for at, run in others):
            return True
        i = data.find(longest, i + 1)
    return False


def caption_scan(path, probe):
    """The scan of every packet of the picture of the file at path (picture_stream) for a closed-caption signature,
    none decoded, by the plan (its scan, CAPTION_SCAN), as a record keeps it, by its stream index: {index: {form,
    codec, complete, packets, span, captions, hdr10plus, sizeBytes, qh1, sha256, endsAt, chapters, firstFrame}}. It reads every byte of the file, three times:
    it is asked for only when a deletion of the original is considered, never for every analysis. Of a complete scan
    hdr10plus says whether a packet carries HDR10+ (the plan's signature of it), sha256 is the whole file's, and endsAt
    where what the packets are of ends in it (contents_end), left out where that can't be told; chapters is how many a Matroska
    file holds (chapters_in), of which its probe may list fewer, and firstFrame what the first decoded frame says of its light
    (first_frame), which its probe may say otherwise.

    The file is opened once, and everything is that open file's: its size and its qh1, which a complete scan carries
    (sizeBytes, qh1) for the gate to hold it to its record's, and the bytes ffmpeg reads, which is given the open
    file (/dev/fd) and never the path. Another file put at the path meanwhile is not the one read, and the scan does
    not say it is. ffmpeg reads it as the container the probe found (-f), where the closed lists have it.

    One ffmpeg copies the packets twice in one read of the file: their bytes, searched for the signatures of the
    picture's codec, and their listing (framecrc: each one's times and size). Every packet: those before the first
    keyframe (-copyinkf), and those an MP4's edit list hides (-ignore_editlist). captions is true at the first
    packet that carries one, and the scan ends there. complete is true only where ffmpeg, stopping at the first
    error (-xerror), exited 0 and said nothing, its listing could be read whole, names the codec the probe gives and
    counts exactly the bytes it handed on; where a second reader of the file, ffprobe, lists as many packets of as many bytes
    (packets_again), for a disk that says a file ends where it doesn't ends a reader without an error; where a transport stream carries nothing of the
    picture behind the last packet listed (TransportPackets), for one disk may end both there; where what was read
    for the first frame is whole by that listing; where each read of the walk through the file (contents_end, chapters_in) gave what it
    asked for (WholeReads); where the file was hashed to its size; and where the file is the same after all of it as before (file_identity); packets and span ({start, end}: the first presentation
    time to the last one's end, on the file's own timeline) are kept of such a scan alone, for the gate to hold it
    to the file's length by (scan_tells_none); and so are, from that second reader's listing, how many lines each subtitle stream of the file has
    (subtitles) and when its picture and each of its sounds start (starts). A scan that ended otherwise is complete false: it tells nothing.

    Empty for a file without such a stream, of a codec the plan knows no signature of, without ffmpeg, of
    which ffmpeg handed on nothing, or at a path that can't be read as a file: what can't be named can't be shown to
    be the same after the scan as before it. Nothing is written. It runs under the plan's bounds for it; one that hands
    nothing on for stallS seconds, or is not done after timeoutS, is killed, and CaptionsTimeout raised."""
    v = picture_stream(probe)
    codec = str((v or {}).get("codec_name"))
    if v is None or codec not in CAPTION_SCAN["codecs"] or not shutil.which("ffmpeg"):
        return {}
    original = open_original(path)
    if original is None:
        return {}
    with original:
        return scan_open(original, path, probe, v, codec)


def scan_open(original, path, probe, v, codec):
    """caption_scan() of the picture v, of codec, of the open file original; path only names it in what is raised."""
    bounds, before = CAPTION_SCAN["bounds"], file_identity(original)
    if before is None:
        return {}
    name = (probe.get("format") or {}).get("format_name")
    mp4 = name == CHAPTER_CONTAINER
    original.seek(0)  # /dev/fd may share the place the file is read at
    listing, handed = os.pipe()
    each = ["-map", f"0:{v['index']}", "-c", "copy", "-copyinkf", "-copypriorss", "1", "-f"]
    try:
        p = subprocess.Popen(["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-threads", str(bounds["threads"]),
                              *(["-ignore_editlist", "1"] if mp4 else []),
                              *(["-f", name.split(",")[0]] if name in CONTAINERS else []),
                              "-copyts", "-i", f"/dev/fd/{original.fileno()}",
                              *each, "data", "pipe:1", *each, "framecrc", f"pipe:{handed}"],
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             pass_fds=(handed, original.fileno()), preexec_fn=lambda: read_bounds(bounds))
    except (OSError, subprocess.SubprocessError):
        os.close(listing)
        return {}
    finally:
        os.close(handed)
    moved, said = threading.Event(), []
    until = time.monotonic() + bounds["timeoutS"]
    seen = {"packets": 0, "bytes": 0, "base": None, "codec": None, "start": None, "end": None, "sound": True}

    def errors():
        for line in p.stderr:
            if len(said) < 20:
                said.append(line)

    def packets():
        with os.fdopen(listing, "rb") as lines:
            for line in lines:
                moved.set()
                if line.startswith(b"#"):
                    base = re.match(rb"#tb 0: ([0-9]+)/([0-9]+)\s*$", line)
                    if base and int(base.group(2)):
                        seen["base"] = int(base.group(1)) / int(base.group(2))
                    named = re.match(rb"#codec_id 0: (\S+)\s*$", line)
                    if named:
                        seen["codec"] = named.group(1).decode("ascii", "replace")
                    continue
                m = re.match(rb"\s*0,\s*(-?[0-9]+),\s*(-?[0-9]+),\s*([0-9]+),\s*([0-9]+),\s*0x", line)
                if m is None or seen["base"] is None:
                    seen["sound"] = False
                    continue
                pts, length = int(m.group(2)), int(m.group(3))
                seen["packets"] += 1
                seen["bytes"] += int(m.group(4))
                if pts != -1 << 63:  # a packet ffmpeg gives no presentation time
                    at, to = pts * seen["base"], (pts + length) * seen["base"]
                    seen["start"] = at if seen["start"] is None else min(seen["start"], at)
                    seen["end"] = to if seen["end"] is None else max(seen["end"], to)

    readers = [threading.Thread(target=f, daemon=True) for f in (errors, packets)]
    for r in readers:
        r.start()
    stalled = watched(p, moved, until)
    signatures = [signature_of(x) for x in CAPTION_SCAN["signatures"][CAPTION_SCAN["codecs"][codec]]]
    plus = [signature_of(x) for x in CAPTION_SCAN["hdr10plus"]]
    keep = max(length for length, _ in signatures + plus) - 1
    found, light, tail, total = False, False, b"", 0
    try:
        while True:
            chunk = p.stdout.read(SIGNATURE_CHUNK)
            moved.set()
            if not chunk:
                break
            total += len(chunk)
            data = tail + chunk
            if any(signed(data, x) for x in signatures):
                found = True
                break
            light = light or any(signed(data, x) for x in plus)
            tail = data[-keep:]
    finally:
        p.stdout.close()
        if found:
            p.kill()
        code = p.wait(timeout=60)
        moved.set()
        for r in readers:
            r.join(timeout=60)
    scan = {"form": CAPTION_SCAN["form"], "codec": codec, "complete": False, "captions": found}
    if found:
        return {v["index"]: scan}
    if stalled.is_set():
        raise CaptionsTimeout(f"ffmpeg handed nothing of stream {v['index']} of {path} on for {bounds['stallS']} s, "
                              f"or was not done after {bounds['timeoutS']} s")
    if not total:
        return {}
    if code == 0 and not said and seen["sound"] and seen["bytes"] == total and seen["start"] is not None \
            and seen["codec"] == codec and not any(r.is_alive() for r in readers):
        opened = Opened(path, original, name)
        first = first_frame(opened, v)
        texts, sounds = ([x for x in probe["streams"] if x.get("codec_type") == kind] for kind in ("subtitle", "audio"))
        again = packets_again(opened, v, first[1], until, texts, sounds) if first else None
        if again is None or again[0] != (seen["packets"], total, True):
            return {v["index"]: scan}
        stream = TransportPackets(probe, v, again[1]) if name == "mpegts" else None
        try:
            whole = sha256_of(original, until, stream and stream.take)
            to_its_end = original.tell() == before[2]
        except TimeoutError:
            raise CaptionsTimeout(f"{path} was not read whole after {bounds['timeoutS']} s") from None
        try:
            walked = WholeReads(original, before[2])
            more = {"endsAt": stream.end(before[2]) if stream else contents_end(walked, name, before[2], probe),
                    "chapters": chapters_in(walked, before[2]) if name == CONTAINERS[0] else None,
                    "firstFrame": first[0], "subtitles": again[2], "starts": again[3]}
        except OSError:
            return {v["index"]: scan}
        if whole is not None and to_its_end and (stream is None or stream.to_the_last()) and file_identity(original) == before:
            scan.update(complete=True, packets=seen["packets"],
                        span={"start": round(seen["start"], 3), "end": round(seen["end"], 3)},
                        hdr10plus=light, sizeBytes=before[2], qh1=before[4], sha256=whole,
                        **{k: x for k, x in more.items() if x is not None})
    return {v["index"]: scan}


def norm_stream(s, head=None, captions=None, signature=None):
    """One stream of a probe as a record keeps it. head is an attachment's first bytes, where they were
    read (attachment_heads): what its role is told by when its MIME type and its name say nothing.
    captions are a video stream's caption read, where it was read (caption_windows: {windows, span, gop, sizeBytes,
    qh1}, or its windows alone): the stream keeps its windows (captionWindows), the span it measured (captionSpan),
    its gop (captionGop) and the file they were read of (captionSizeBytes, captionQh1), and carries closed captions when a window shows them; without them only a
    probe that decoded a frame of it says it carries them, and one that says none may not have looked.
    signature is the scan of its packets for a caption signature, where they were read for one (caption_scan), or
    only whether they carry one (caption_signature): it keeps the scan (captionScan) and what it says
    (captionSignature), and carries closed captions where they do. Of a scan cut short that found none it keeps
    nothing: it says no more than none does, and a record that kept it would hold its original against every later read. A
    subtitle or data stream that is closed captions of its own (caption_stream) says so (closedCaptions)."""
    t = s.get("codec_type")
    tags = s.get("tags") or {}
    language, raw = lang(tags.get("language"))
    base = {"index": s["index"], "codec": s.get("codec_name"), "language": language, "languageRaw": raw,
            "title": text(tags.get("title")), "dispositions": dispositions(s)}
    if t == "video":
        read = captions if isinstance(captions, dict) else {"windows": captions}
        windows = caption_windows_of(read.get("windows"))
        scan = scan_of(signature)
        if scan is not None or scan_shows(signature):
            signature = True if signature["captions"] else False if signature["complete"] else None
        base.update({
            "type": "video", "profile": s.get("profile"),
            "level": s.get("level") if isinstance(s.get("level"), (int, float)) and s.get("level") >= 0 else None,
            "bitDepth": bit_depth(s), "pixelFormat": s.get("pix_fmt"), "width": s.get("width"),
            "height": s.get("height"), "sampleAspectRatio": ratio(s.get("sample_aspect_ratio")),
            "displayAspectRatio": ratio(s.get("display_aspect_ratio")),
            "frameRate": s.get("avg_frame_rate") if s.get("avg_frame_rate") not in (None, "0/0") else s.get("r_frame_rate"),
            "fieldOrder": s.get("field_order"), "bitrate": num(s.get("bit_rate")),
            "colour": {"primaries": s.get("color_primaries"), "transfer": s.get("color_transfer"),
                       "matrix": s.get("color_space"), "range": s.get("color_range")},
            "hdr": hdr_info(s), "stereo3d": stereo3d(s),
            "closedCaptions": bool(s.get("closed_captions")) or windows_show(windows) or signature is True,
            "encoder": text(tags.get("ENCODER") or tags.get("encoder")),
        })
        if windows is not None:
            base["captionWindows"] = windows
            span = read.get("span") if isinstance(read.get("span"), dict) else {}
            if gate_number(span.get("start")) is not None and gate_number(span.get("end")) is not None:
                base["captionSpan"] = {"start": round(float(span["start"]), 3), "end": round(float(span["end"]), 3)}
            if gate_number(read.get("gop")) is not None and read["gop"] >= 0:
                base["captionGop"] = round(float(read["gop"]), 3)
            if isinstance(read.get("ffprobe"), str) and read["ffprobe"]:
                base["captionFfprobe"] = read["ffprobe"]
            if None not in file_told(read):
                base["captionSizeBytes"], base["captionQh1"] = file_told(read)
        if isinstance(signature, bool):
            base["captionSignature"] = signature
        if scan is not None and (scan["complete"] or scan["captions"]):
            base["captionScan"] = {k: scan[k] for k in SCAN_KEYS if k in scan}
        return base
    if t == "audio":
        codec = (s.get("codec_name") or "").lower()
        profile = s.get("profile") or ""
        channels = num(s.get("channels")) or 1
        c = claim(tags.get("title"))
        if c is not None:
            c["contradictsActual"] = claim_contradicts(c, codec, channels)
        base.update({
            "type": "audio", "profile": profile or None, "channels": channels,
            "channelLayout": s.get("channel_layout"), "sampleRate": num(s.get("sample_rate")),
            "bitDepth": num(s.get("bits_per_raw_sample")) or None,
            "bitrate": num(s.get("bit_rate")) or num(tags.get("BPS")),
            "lossless": sound_kind(codec, profile)[0], "objectAudio": sound_kind(codec, profile)[1],
            "titleClaim": c, "encoder": text(tags.get("ENCODER") or tags.get("encoder")),
        })
        base["purpose"], base["purposeFrom"] = audio_purpose(s)
        base["variant"] = title_variant(tags.get("title"))
        return base
    if t == "subtitle":
        codec = (s.get("codec_name") or "").lower()
        events = next((num(v) for k, v in tags.items() if k.upper().startswith("NUMBER_OF_FRAMES")), None)
        base.update({"type": "subtitle", "form": subtitle_form(codec),
                     "styled": codec in STYLED_SUBS, "variant": title_variant(tags.get("title")),
                     "events": events})
        base["purpose"], base["purposeFrom"] = subtitle_purpose(s)
        if caption_stream(s):
            base["closedCaptions"] = True
        return base
    if t == "attachment":
        fname, mime = tags.get("filename"), tags.get("mimetype")
        role = attachment_role(mime, fname, head)
        base.update({"type": "attachment", "filename": text(fname), "mimetype": text(mime), "role": role})
        if role == "font" and attachment_role(mime, fname) != "font":
            base["signature"] = font_signature(head)
        return base
    base.update({"type": "data"})
    if caption_stream(s):
        base["closedCaptions"] = True
    return base


def infer_forced_by_size(streams):
    """An untitled, unflagged subtitle with a small fraction of the events of the full track in its
    language translates a few lines, not the film: it is a forced track."""
    subs = [x for x in streams if x["type"] == "subtitle"]
    for x in subs:
        if x["purposeFrom"] != "assumed" or not x.get("events"):
            continue
        peers = [y["events"] for y in subs if y is not x and y.get("events")
                 and primary_language(y.get("language")) == primary_language(x.get("language"))]
        if peers and max(peers) >= 300 and x["events"] < 0.1 * max(peers):
            x["purpose"], x["purposeFrom"] = "forced", "content"


# ---------------------------------------------------------------- essence
# What a file carries (source_essence) and what a package does (package_essence) are the shared gate block's, below:
# every reader computes both from the records, and trusts neither as it is stated.
def counts_of(doc, keys):
    """The counts of doc (a dict) by keys, each a whole number from 0, and those alone."""
    return {k: doc[k] for k in keys if isinstance(doc.get(k), int) and not isinstance(doc.get(k), bool)
            and doc[k] >= 0}


def scan_block(scan):
    """A package's scan as its record keeps it, from the manifest's — the transcoder's contract's, as the
    packager copies it: what was done (done) and found (found), in the words it says them in, known here
    (SCAN_DONE, SCAN_FOUND) or not; the words of how (SCAN_WORDS: what judged it, the field order it was
    marked with and the one taken and what named it, the package's frame rate, the filters), each a text
    or null, and whether the examination saw that order (orderSeen, or null); the counts of the
    examination (idet: SCAN_COUNTS, and its windows, SCAN_WINDOWS), left out where it gives none; and
    what the read-through of the whole title found (verified: VERIFIED_FLAGS, VERIFIED_WORDS and
    VERIFIED_COUNTS, and the codec of the stream and the qh1 of the file it read, where it gives them; its
    form not where the scan leaves out a word of how, or why, which would read as null: nothing done),
    left out where none ran. None for a manifest without one. One that says what was done and not what was
    found was found unknown, and so was one that says neither, or is no object: it is there, and can't be read;
    and one that says what was found and not what was done did nothing it names (done null).

    A value the manifest gives and the record can't keep - a count that is no whole number from 0, a word that
    is no text as it stands, an examination that is no object - must not read as one that was never given: the
    read-through's ok is null then, which keeps the title (scan_holds). But for what says which file and stream were
    read, in which form and at which frame rate (form, streamIndex, codec, sizeBytes, qh1, frameRate): a proof
    without one of those is none, and holds nothing, as one with another's."""
    if scan is None:
        return None
    scan = scan if isinstance(scan, dict) else {}
    out = {"found": text(scan.get("found")) or "unknown", "done": text(scan.get("done")),
           **{k: text(scan.get(k)) for k in SCAN_WORDS},
           "orderSeen": scan["orderSeen"] if isinstance(scan.get("orderSeen"), bool) else None}
    changed = lambda doc, kept, words: any(doc.get(k) is not None and kept[k] != doc[k] for k in words)  # noqa: E731
    lost = lambda doc, kept, keys: any(k in doc and k not in kept for k in keys)  # noqa: E731
    unread = changed(scan, out, [k for k in SCAN_WORDS if k != "frameRate"]) \
        or scan.get("orderSeen") is not None and out["orderSeen"] is None
    idet = scan.get("idet")
    if "idet" in scan and not isinstance(idet, dict):
        unread = True
    if isinstance(idet, dict):
        counts = counts_of(idet, SCAN_COUNTS)
        windows = counts_of(idet.get("windows"), SCAN_WINDOWS) if isinstance(idet.get("windows"), dict) else {}
        unread = unread or lost(idet, counts, SCAN_COUNTS) or "windows" in idet and (
            not isinstance(idet["windows"], dict) or lost(idet["windows"], windows, SCAN_WINDOWS))
        if windows:
            counts["windows"] = windows
        if counts:
            out["idet"] = counts
    verified = scan.get("verified")
    if isinstance(verified, dict):
        out["verified"] = {**{k: verified[k] if isinstance(verified.get(k), bool) else None for k in VERIFIED_FLAGS},
                           **{k: text(verified.get(k)) for k in VERIFIED_WORDS},
                           **counts_of(verified, VERIFIED_COUNTS),
                           **({"codec": verified["codec"]} if isinstance(verified.get("codec"), str) and verified["codec"]
                              else {}),
                           **{k: verified[k] for k in ("qh1", "sha256") if sha256_told(verified, k)}}
        # null is what these words say where nothing was done, and what a word left out becomes here: a scan that
        # leaves one out has not said it, so its values are not those of the form it names
        if not all(k in scan for k in SCAN_WORDS) or "why" not in verified:
            out["verified"].pop("form", None)
        if unread or changed(verified, out["verified"], VERIFIED_WORDS) or lost(
                verified, out["verified"], [k for k in VERIFIED_COUNTS if k not in ("form", "streamIndex", "sizeBytes")]):
            out["verified"]["ok"] = None
    return out


CODEC_FAMILY = [("aac", r"^(mp4a\.40|aac)"), ("ac3", r"^(ac-3|ac3)"), ("eac3", r"^(ec-3|eac3)"),
                ("opus", r"^opus"), ("flac", r"^(fLaC|flac)"), ("alac", r"^alac"), ("truehd", r"^(truehd|mlp)"),
                ("dts", r"^dts"), ("hevc", r"^(hev1|hvc1|hevc)"), ("h264", r"^(avc1|avc3|h264)"),
                ("av1", r"^av0?1"), ("vp9", r"^vp0?9")]


def codec_family(codec):
    """'mp4a.40.2' and 'aac' are the same codec under two names; a package advertises the MP4 name
    and a probe reports the library name, so they are compared as families."""
    c = (codec or "").strip().lower()
    for family, pat in CODEC_FAMILY:
        if re.match(pat, c):
            return family
    return c


def losses_against(src, pkg_essence, streams, renditions, subs):
    """Every way the package is poorer than the original, in the package record's own terms. A source
    track is packaged once, as its stereo rendition, so only those count for a track that was dropped;
    its 5.1 companion counts for the codecs the package carries."""
    out = []
    a = [x for x in streams if x["type"] == "audio"]
    v = [x for x in streams if x["type"] == "video" and not x["dispositions"].get("attachedPic")]
    sub = [x for x in streams if x["type"] == "subtitle"]
    auds = renditions.get("audio") or []
    vids = renditions.get("video") or []
    if src.get("maxAudioChannels", 0) > pkg_essence.get("maxAudioChannels", 0):
        out.append({"kind": "audio-downmix",
                    "detail": f"{src['maxAudioChannels']}ch -> {pkg_essence.get('maxAudioChannels', 0)}ch",
                    "sourceStreamIndex": a[0]["index"] if a else None})
    codecs = sorted({codec_family(x.get("codec")) for x in a})
    packaged = sorted({codec_family(x.get("codec")) for x in auds + (renditions.get("audioSurround") or [])})
    if codecs and any(c not in codecs for c in packaged):
        out.append({"kind": "audio-codec", "detail": f"{'/'.join(codecs)} -> {'/'.join(packaged)}",
                    "sourceStreamIndex": a[0]["index"] if a else None})
    if len(a) > len(auds):
        out.append({"kind": "audio-dropped", "detail": f"{len(a) - len(auds)} of {len(a)} audio track(s) not packaged",
                    "sourceStreamIndex": None})
    if v and vids and (v[0].get("height") or 0) > (vids[0].get("height") or 0):
        out.append({"kind": "video-resolution", "detail": f"{v[0]['height']}p -> {vids[0]['height']}p",
                    "sourceStreamIndex": v[0]["index"]})
    if (src.get("videoBitDepth") or 0) > (pkg_essence.get("videoBitDepth") or 0):
        out.append({"kind": "video-bitdepth",
                    "detail": f"{src['videoBitDepth']}bit -> {pkg_essence.get('videoBitDepth')}bit",
                    "sourceStreamIndex": v[0]["index"] if v else None})
    if src.get("hdr10Metadata") and not pkg_essence.get("hdr10Metadata"):
        out.append({"kind": "dynamic-range", "detail": "HDR10 metadata not carried into the package",
                    "sourceStreamIndex": v[0]["index"] if v else None})
    if src.get("dolbyVision") and not pkg_essence.get("dolbyVision"):
        out.append({"kind": "dolby-vision", "detail": "Dolby Vision layer not carried into the package",
                    "sourceStreamIndex": v[0]["index"] if v else None})
    if src.get("stereo3d") and not pkg_essence.get("stereo3d"):
        out.append({"kind": "stereo3d", "detail": "3D presentation not carried into the package",
                    "sourceStreamIndex": v[0]["index"] if v else None})
    if len(sub) > len(subs):
        out.append({"kind": "subtitle-dropped",
                    "detail": f"{len(sub) - len(subs)} of {len(sub)} source subtitle track(s) not packaged",
                    "sourceStreamIndex": None})
    if src.get("styledSubtitles") and not pkg_essence.get("styledSubtitles"):
        out.append({"kind": "subtitle-styling", "detail": "ASS/SSA typesetting flattened", "sourceStreamIndex": None})
    if src.get("closedCaptions") and not pkg_essence.get("closedCaptions"):
        out.append({"kind": "closed-captions-dropped", "detail": "embedded CEA-608/708 captions not carried",
                    "sourceStreamIndex": v[0]["index"] if v else None})
    if src.get("fonts") and not pkg_essence.get("fonts"):
        out.append({"kind": "attachments-dropped", "detail": "attached fonts not carried", "sourceStreamIndex": None})
    return out


# ==== the deletion gate, shared ====
# From here to the end of this block the text is the same, byte for byte, in tools/libv2_records.py,
# tools/validate-library-v2.py and tools/library-v2-rebuild.py: every reader computes the gate with it, and
# test-library-v2-tools.py holds the three copies equal. It needs nothing but the modules json and re.
#
# A picture's closed captions are read in windows, by ONE plan for every reader: library/v2/caption-windows.json,
# whose bytes are CAPTION_PLAN_JSON here, held to the file by test-library-v2-tools.py and to its pinned sha256
# by every repository that vendors it. It is data the code checks itself against, not configuration: nothing
# reads it at run time from a path a setting could change. The plan's span is what the gate knows without
# reading (plan_of: the stored probe's picture start_time + duration); the start, then 10, 30, 50, 70 and 90 %
# of it, each but the start at most CAPTION_TAIL_S short of its end (plan_places), CAPTION_PACKETS packets
# each, at least CAPTION_MIN_FRAMES of them decoded (half, and 24 at least), each starting at its place by
# the plan's slack (window_lands: max(10 s, gop + 0.5 s), up to 30 s before it where no keyframe lies between,
# of a gop of 0 within the tolerance alone). A read whose span is not the plan's within the tolerance
# (caption_tolerance: a frame step and 0.5 s) tells nothing. Where two places lie closer than a window reaches (plan_short), the picture is read
# whole (a window that says so, whole, and counts its packets), and tells none only where every packet of it
# was decoded (windows_tell_none). Windows are samples: they never tell none alone. None is told only where a scan
# of every packet of the picture (the plan's scan: captionScan of a record, scan of a deletion's captionsRead),
# asked for when a deletion is considered, tells none beside them (read_tells_none); a read without one is not known.
CAPTION_PLAN_JSON = r'''{
  "schema": "zaentrum.library.caption-windows/2",
  "note": "The plan every reader of an original's closed captions reads its windows by, and the data it checks itself against: not configuration. tools/libv2_records.py carries these bytes in its code and its tests hold them to this file; every other reader vendors this file, pinned by its sha256, and a copy that differs fails its build. No installation edits it, and nothing reads it from a path a setting could change.",
  "start": true,
  "at": [0.1, 0.3, 0.5, 0.7, 0.9],
  "minRate": 1,
  "endTolerance": {"frameSteps": 1, "s": 0.5, "words": "frameStep + 0.5: one frame step of the picture plus 0.5 s, the same on every side: both the start and the end of a read's measured span, and both the first frame and the end of a whole read, lie within it of the plan's span"},
  "tailS": 30,
  "packets": 48,
  "minFrames": 24,
  "packetsShare": 0.5,
  "gopPackets": 1200,
  "placeSlack": {"s": 10, "gopPlus": 0.5, "backS": 30, "words": "a window's first frame lies within max(10 s, gop + 0.5 s) of its place, before or after it; or up to backS before it where the packets from its seek show no keyframe between its first frame and its place (keyframeBefore); of a gop of 0 a window counts only at its own place, within endTolerance"},
  "shortReach": {"packets": 48, "gop": true, "s": 0.5, "words": "packets x frameStep + gop + 0.5"},
  "wholeLeadingMax": 16,
  "again": {"gop": true, "words": "a window that decoded fewer frames than it needs (packetsShare, minFrames) is read once more, packets and the packets of a gop (gop / frameStep) from the same place, the start's from the file's first packet: in a transport stream a seek lands between two keyframes, and a decoder gives nothing before the next. What the second read decoded is the window where it is more; it counts by the same rules"},
  "soundTail": {"maxS": 10, "frameSteps": 1, "words": "where the stored probe is Matroska and gives the picture no duration, its picture may end up to maxS before the file: where every tag of the picture that starts DURATION is a time h:mm:ss.f, the longest of them is where it ends, that is more than endTolerance and at most maxS before the file's end, and a sound's own such tag ends within endTolerance of the file's end. The scan of its packets then ends within frameSteps of that tag, to a millisecond, not within endTolerance: a tag that is short would else let a package be short by as much again. Any other picture ends where the file does, and is held where it doesn't; so is one that runs on past such a tag, or starts late in a file whose tags count from its own start"},
  "bounds": {"threads": 1, "addressSpaceMiB": 1280, "cpuS": 600, "timeoutS": 180},
  "scan": {
    "form": 5,
    "codecs": {"h264": "sei", "hevc": "sei", "av1": "t35", "mpeg1video": "userData", "mpeg2video": "userData"},
    "signatures": {"t35": ["b500314741393403", "b500314741393404", "b500314741393405"], "sei": ["b500314741393403", "b500314741393404", "b500314741393405", "04..b5002f03"], "userData": ["000001b24741393403", "000001b2434301f8", "000001b20301", "000001b20381", "000001b20502", "000001b2bb02", "000001b29902", "000001b24741393404", "000001b24741393405", "000001b20209", "000001b20602", "000001b273522106"]},
    "hdr10plus": ["b5003c000104"],
    "firstFrame": [48, 480],
    "bounds": {"threads": 1, "addressSpaceMiB": 1280, "cpuS": 7200, "stallS": 120, "timeoutS": 21600},
    "words": {
      "read": "every packet of the picture, none decoded, from the file's first to its last - those before the first keyframe and those an MP4's edit list hides among them - searched for the signatures of its codec's kind (codecs), across the packets' borders too. A signature is bytes in hex, two digits a byte, and .. is one byte of any value. t35, A53 cc_data in an ITU-T T.35 message (country b5, provider 0031, GA94, type 3) as AV1 carries it, and beside it the two other kinds of line 21 data GA94 carries, additional EIA-608 data (type 4) and luma PAM data (type 5); sei, the same as H.264 and HEVC carry it, prefix or suffix, and DirecTV's message (country b5, provider 002f, type 3) behind its SEI payload type 04 and its size of one byte: the message's four bytes alone would be met by chance in every few GB, the five fixed ones in about one file in eleven of 100 GB, which is kept then without need; userData, A53, DVD, SCTE-20 and Dish Network (05 02) captions in an MPEG-1 or MPEG-2 picture's user data, every form a release of ffmpeg's decoder reads - an older one not the last, so a decoded window may show none of it -, and the forms it does not: the two ReplayTV recorders write (bb 02, 99 02), GA94 of types 4 and 5, and what other readers of captions know, Divicom's (02 09), DirecTV's (06 02) and a GXF file's line 21 packets (73 52 21 06). A picture of a codec that is not in codecs is not scanned, and is not known. The same packets, of every codec, are searched for HDR10+ (hdr10plus): SMPTE ST 2094-40 in an ITU-T T.35 message, country b5, provider 003c, code 0001, application 04. A scan of form 1 did not look for it, nor hash the file; one of form 2 said where what it read ends (endsAt) without a look at what lies among a Matroska file's attachments and cues, and one of form 3 without one at its tracks, its chapters and its tags' binaries, at what lies among an MP4's tables and at where they say its samples are, and at an AVI's index; one of form 4 did not say when its picture and its sounds start",
      "record": "{form, codec, complete, packets, span, captions, hdr10plus, sizeBytes, qh1, sha256, endsAt, chapters, firstFrame, subtitles, starts}: form, this form's number; codec, the codec the picture was read as; captions, whether a packet carries a signature, true being enough on its own however far the scan came; complete, whether it was read to its end without an error, a line on stderr or a bound hit, the file the same after it as before; packets and span, of a complete scan, how many packets it read and their first presentation time to the last one's end; sizeBytes and qh1, required of a complete scan, the size and the qh1 (sha256(first 64 KiB || last 64 KiB || uint64be(size)), as a source record's file.fixity writes it) of the file it read, both taken from the open file it read, before the first packet and again after the last, never from a path before or after: what binds the scan to the file; hdr10plus and sha256, required of a complete scan from form 2 on, whether a packet carries the signature of HDR10+, and the sha256 of every byte of the file, read from the same open file after the packets and before the last look at it: a qh1 is of the file's two ends alone; endsAt, where what the packets are of ends in the file, in bytes from its start, the file's size where nothing else is in it: a Matroska file's one segment, an MP4's one movie, each byte of whose data its tracks' tables name, counted once, an AVI's chunks, each with at most 64 KiB in parts no reader looks at (free boxes, void elements, junk, data no table names, what stands among an MP4's tables or behind their entries, a Matroska tag's binary, what is no entry of an AVI's index) and 1 MiB of metadata around the tables, a Matroska file with 1 MiB of cues at most and as many attached files and tracks as the probe lists, what lies beside those among its attachments being in a part no reader looks at; zeros, read as such, hold nothing and count for none, up to 16 MiB of them in a Matroska file's voids before its first cluster, room kept for an index, or behind an MP4's last box where its tables name no more than its data holds and nothing in it says that a part of it lies there; a transport stream's packets to the last byte, with at most 64 KiB of streams the probe does not list; left out where that can't be told; chapters, of a Matroska file, how many it holds, those of every edition, those in a chapter and those behind its clusters counted: a probe lists fewer of them, and the version's record keeps those the probe lists, so another number is a loss of its own (chapters), and so is none given; firstFrame, {primaries, transfer, matrix, sideData}, what the first decoded frame of the picture says of its light, its colours by ffprobe's names, null each where it says none, and the types of its side data: the frame of the first of as many packets as firstFrame's first number, or as its second where those give none, read from the same open file; subtitles, required of a complete scan from form 5 on, [{index, events}], one for each subtitle stream of the file, none where it has none: events, how many of its packets hold a line or a picture, counted in the second reader's read of the packets, null where they don't tell it (a transport stream's, one for a part of a picture; teletext, its pages over and over); and starts, required of one from form 5 on too, [{index, at, priming}], one for the picture and one for each sound of the file: at, when it starts, in seconds on the file's own timeline, to a thousandth: the picture at the presentation time of its first keyframe, a sound at that of its first packet; its decoding time where the container keeps no other (an AVI); null where no packet tells it; priming, how long the samples are that the sound's codec put in front of it, in seconds, to a thousandth, never counted in at: of a Matroska file the probe's initial_padding over its sample_rate, of an MP4 the first packet's skip_samples times the stream's time_base, the whole fraction, as they count in the track's timescale and not in the sample_rate, null where that is no fraction above 0, 0 of any other container, which has no word for them, and of the picture, null where that can't be told. One release of ffprobe takes them off a sound's start and another doesn't, but these are the same in all; the gate asks a package to be in step by both. at is taken from that same read of the packets, which passes over an MP4's edit lists, so of an MP4 from one more read of the first packets of each, as those lists have them: of pictures they hide, the first one behind them that is shown, null where more packets follow than were read and fewer than wholeLeadingMax of those read lie behind it. A probe reads the first few MB of a file alone, and may give a stream whose first packet lies behind them the start of another: no start_time of it says where a sound starts (soundStart). A probe may give the colours a container writes, and a stream may say others, or have HDR10 metadata no container lists: the wider range of the two counts; what one of them leaves open, naming no transfer but a sign of another range than SDR, is not known, unless the other names PQ or HLG; a transfer on no list in either, or PQ in one and HLG in the other, is not known whatever else is said; and a scan that doesn't say it leaves the range unknown (videoRange). The windows of a read name the file they were read of the same way, sizeBytes and qh1 beside them (a record's captionSizeBytes and captionQh1), taken from the open file before the first window and again after the last, and each counts its interlaced frames (interlacedFrames): windows that name no file, or leave a count out, tell nothing, and those of another file than the record's hold the original, whatever the scan beside them says. A source record keeps a scan only where it is complete or captions is true, and one of an older form whose captions is false counts as no scan",
      "none": "a scan tells none only where it can be read whole as record says, with no key but its own, its sizeBytes and its qh1 are both the source record's (file.sizeBytes, file.fixity.qh1; a record without either is one no scan speaks for), its sha256 is the record's where that gives one (file.fixity.sha256), its endsAt is its sizeBytes, its form is this one, its codec is in codecs and is the stored probe's picture's, it is complete, captions is false, packets is at least the number of pictures the container says it holds (the most any count of the stored probe's picture says, nb_frames or a tag that starts NUMBER_OF_FRAMES, each in digits alone; none given holds nothing, one that can't be read tells no none), packets x frameStep >= end - start - endTolerance, and both ends of its span lie within endTolerance of the plan's, the end within a frame step where the picture's own tag gave the plan's (soundTail)",
      "notSeen": "a scan that tells none tells it of these signatures and of nothing else. Closed captions it does not see, and no decoded window does either unless its decoder exports them: a T.35 message of another country, provider or identifier than those above, DirecTV's of 255 bytes or more, or one in an SEI message of another payload type (a user data unregistered one, type 5, among them); user data of an MPEG-1 or MPEG-2 picture that begins otherwise; captions in the picture itself, line 21 in its first lines or text burnt in; data a container keeps beside a packet and not in it (a Matroska block's additions); a part of the file its demuxer does not hand on (samples of a second description), but for what endsAt says; and anything in a stream that is encrypted. Streams of captions of their own, and heights that keep line 21, are the closed lists' to say. Nor does hdr10plus see what a container keeps beside a packet, or another maker's metadata of a scene's light, but what the first frame has of it. firstFrame is that one frame alone: a picture whose range or metadata change behind it says no more than its beginning",
      "when": "only when a deletion of the original is considered, never for every analysis: it reads every byte of the original. A read without a scan is one of windows alone, and is not read again to be safe: it is not known"
    }
  },
  "words": {
    "picture": "the stored probe's film: its one video stream that is no cover by the closed lists' rule, a cover being all of these - marked as an attachment (the attached_pic disposition as the number 1 or true, or both a filename and a mimetype tag, never one alone), of a cover's codec (mjpeg, png, bmp; its mimetype, where it has one, image/*, and never in the codec's stead), of at most one frame by every count it is given (nb_frames, a tag that starts NUMBER_OF_FRAMES), each in digits alone - a count that is there but can't be read is no cover's - and of no length of its own (no tag that starts DURATION) -, wherever a cover lies; any other video stream may be the picture: where none is, or two could each be it, there is no plan",
    "end": "the stored probe's picture start_time + duration; the format's start_time where the picture gives none; where it gives no duration, the record's container.durationMs, and the format's duration only where the record gives none; but for a Matroska file whose sound runs on after the picture, the end its own tag gives the picture (soundTail)",
    "frameStep": "one over the stored probe's picture avg_frame_rate, or its r_frame_rate only where avg_frame_rate is exactly the text 0/0, each a ratio num/den of digits alone (no space, sign or point): what the gate can know without reading; an avg_frame_rate that is missing or no such ratio gives no plan, with no fallback to r_frame_rate, and so does a stated rate below minRate frames a second (0/1 among them); without a plan the read is not known; no reader measures a frame step of its own, which the gate could not check",
    "wholeComplete": "packets - leading <= frames <= packets: leading the stream's own leading pictures, the packets before its first keyframe in decode order and the first gop's packets timed before that keyframe, at most wholeLeadingMax; a decoder that outputs the leading pictures too is complete as well; a read that gives no leading is not complete; every picture it decoded has a time; and its packets at frameStep cover the plan's span within endTolerance (packets x frameStep >= end - start - endTolerance)"
  },
  "rule": "The picture is the stored probe's film by the closed lists' cover rule (picture); where two streams could each be it there is no plan. The plan's span is what the gate knows without reading: from the stored probe's picture start_time (the format's where the picture gives none) to that plus its duration (where the picture gives none, the record's container.durationMs, and the format's duration only where the record gives none; of a Matroska file whose sound runs on, the end its tag gives the picture, soundTail); frameStep is one over the stored probe's picture avg_frame_rate, or its r_frame_rate only where avg_frame_rate is exactly 0/0 (frameStep); where avg_frame_rate is missing or no ratio, or the probe states a rate below minRate frames a second, there is no plan, and the read is not known. A number that is NaN or Infinity is no number stated. A read places six windows on it: the start, at the start itself, never capped by the tail; then each of at, at start + at x (end - start), at most tailS short of the end and never before the start - never half the span or any other share of it. A reader measures the end of the picture's last video packet, and the first frame of its start: a read whose measured span does not lie with both its start and its end within endTolerance of the plan's start and end fails, and tells nothing; it reports its span beside the file's length (duration), and a validator holds the span a read reports to its record's plan within endTolerance. gop is the longest run between two keyframes among the picture's first gopPackets packets, at frameStep, and 0 where they list fewer than two keyframes; a read reports it, and one whose gop is above gopPackets x frameStep is not known. Each window decodes packets packets from the keyframe its seek lands on, once more and further where they gave too few frames (again), and counts only where it decoded at least packetsShare of them and at least minFrames frames, and its first frame lies at its place by placeSlack. The six tell none only where all six are such windows, one at each place, none shows captions, and their spans, in the order of their places, are disjoint and rise: a file whose gop is 0 never tells none of windows that overlap or don't start at their own places. Where two of the places lie closer than shortReach (packets x frameStep + gop + 0.5 s), as on a span too short for six disjoint windows at most tailS short of its end, the read is the whole picture, every packet decoded: one window at 0, whole: true, with its frames, its packets and its leading pictures (leading) counted. It stands for the six, and tells none only where it is complete by wholeComplete - it decoded every packet but the stream's own leading pictures, the packets before its first keyframe in decode order and the first gop's packets timed before that keyframe, at most wholeLeadingMax, or those too -, none shows captions, and its first frame and its end lie within endTolerance of the plan's start and end. A record tells the two apart by their shape: six windows, or one whole window alone; a picture whose places lie closer than shortReach tells none by a whole read alone, and a whole read of a picture long enough for six windows is accepted too: it is the stronger proof. Every read, a window's, the keyframe listings, the end's and the short picture's whole read alike, runs under the same bounds, on every side: threads decoding threads, addressSpaceMiB of address space, cpuS of CPU time and timeoutS seconds of wall time for each read; a bound that is hit means not known, never none. The scan of every packet (scan) is not bound by these: it has bounds of its own. Windows are samples, and any decoded read shows only what its decoder exports: captions that lie only between two windows, before the first keyframe, after the last window or in an SEI the decoder does not export are not seen. So windows, or a whole read, that show captions are enough to say them, and never say none alone: none is told, of any codec, only where the read tells none as above and a scan of every packet of the picture tells none too (scan, none). Any other read is not known, and the original is kept."
}
'''
CAPTION_PLAN = json.loads(CAPTION_PLAN_JSON)
CAPTION_PACKETS = CAPTION_PLAN["packets"]
CAPTION_WINDOWS = (0.0, *CAPTION_PLAN["at"]) if CAPTION_PLAN["start"] else tuple(CAPTION_PLAN["at"])
CAPTION_TAIL_S = float(CAPTION_PLAN["tailS"])
CAPTION_GOP_PACKETS = CAPTION_PLAN["gopPackets"]
CAPTION_MIN_FRAMES = max(CAPTION_PLAN["minFrames"], -(-CAPTION_PACKETS * CAPTION_PLAN["packetsShare"] // 1))
CAPTION_BOUNDS = CAPTION_PLAN["bounds"]
CAPTION_SCAN = CAPTION_PLAN["scan"]
# The closed lists of how closed captions and fields are carried, kept the same as the analyzer's, by its
# names: the containers (CONTAINERS, ffprobe's format_name); the codecs of the film's picture (VIDEO_CODECS),
# of them those whose packets carry A53 the decoder does not export (SCANNED_CODECS: HEVC's suffix SEI); one
# film, beside attached pictures (an image the container marks as an attached file, of no length of its own:
# COVER_CODECS); streams of captions of their own (CAPTION_CODECS, CAPTION_TAGS); the subtitle streams
# (SUBTITLE_CODECS) and data streams (DATA_CODECS, DATA_TAGS) that carry none; audio and attachments of any
# kind; and no picture of an analog capture's height, whose blanking lines keep line 21 (VBI_HEIGHTS). A file
# with anything off them is one whose captions and fields can't be told (off_list, in the analyzer's offList
# names: container:flv, stream:data:bin_data, video-streams:2, codec:vc1, picture:vbi-lines), and the gate
# keeps it.
CONTAINERS = ("matroska,webm", "mov,mp4,m4a,3gp,3g2,mj2", "mpegts", "mpeg", "avi")
VIDEO_CODECS = ("h264", "hevc", "mpeg1video", "mpeg2video", "av1")
SCANNED_CODECS = ("hevc",)
COVER_CODECS = ("mjpeg", "png", "bmp")
CAPTION_CODECS = ("eia_608",)
CAPTION_TAGS = ("c608", "c708")
SUBTITLE_CODECS = ("subrip", "srt", "ass", "ssa", "webvtt", "mov_text", "text", "microdvd", "hdmv_pgs_subtitle",
                   "dvd_subtitle", "dvb_subtitle", "dvb_teletext")
DATA_CODECS = ("scte_35", "timed_id3", "epg")
DATA_TAGS = ("tmcd",)
# And an MP4's chapter track (chapter_track), by this rule, the same words in the analyzer, the record logic and
# the check made before an original is retired: a data stream is the file's chapter track, and on the list, only where all of these hold in
# the stored probe: the container is the MP4 family (mov,mp4,m4a,3gp,3g2,mj2); the stream is codec_type data,
# codec_name bin_data, codec_tag_string text; the file has chapters; the stream's sample count (nb_frames)
# equals the number of chapters; and it is the file's only such stream. A probe that lacks the tag or the
# count leaves it off the list. A package loses no chapters by it: they come from the catalog's marks, the
# build hands them to the packager, and the version keeps them.
CHAPTER_CONTAINER = "mov,mp4,m4a,3gp,3g2,mj2"
CHAPTER_CODEC, CHAPTER_TAG = "bin_data", "text"
VBI_HEIGHTS = (486, 512, 608)
# The one word, of a picture's field order (ffprobe's field_order) and of a scan's found, that says a picture
# is whole frames, as it is written. Every other — tt, bb, tb, bt, unknown, a word not known here, the same
# word written otherwise, and no field order at all, which is how ffprobe's JSON gives an unknown one — says
# it may be in fields.
WHOLE_FRAMES = "progressive"
# What an original carries that a package can fail to carry, in the terms an original-deleted event accepts.
# 'chapters' is not here (the version keeps the marks, not the file); 'closedCaptions' and 'interlaced' are
# the gate's own rules, which no event accepts (deletion_gate).
LOSS_FLAGS = ("surround", "losslessAudio", "objectAudio", "hdr10Metadata", "dolbyVision", "stereo3d",
              "imageSubtitles", "styledSubtitles", "fonts", "closedCaptions")
LOSS_COUNTS = ("maxAudioChannels", "maxVideoHeight", "videoBitDepth", "subtitleTracks",
               "commentaryTracks", "commentarySubtitles", "audioDescriptionTracks")
LOSS_LANGUAGES = ("audioLanguages", "subtitleLanguages", "sdhSubtitleLanguages", "forcedSubtitleLanguages")


# The largest count the gate reads: a signed 64-bit whole number's, as every reader in every language holds one.
GATE_COUNT_MAX = (1 << 63) - 1


def gate_dict(v):
    """v where it is an object, else an empty one: what a record gives in another shape says nothing."""
    return v if isinstance(v, dict) else {}


def gate_list(v):
    """v where it is a list, else an empty one."""
    return v if isinstance(v, list) else []


def gate_number(v):
    """v where it is a finite number (no boolean, no text, no NaN or infinity, no whole number too large for a
    float), as a float, else None: not stated."""
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return None
    try:
        v = float(v)
    except OverflowError:
        return None
    return v if v == v and abs(v) != float("inf") else None


def gate_digits(v):
    """A count as a probe states it - a whole number from 0 to GATE_COUNT_MAX, or the same written in digits
    alone - as an int, else None: "1e3", " 900", "+900", "0x384", "1_0", 9.0 and ["900"] are no counts."""
    try:
        return gate_count(int(v) if isinstance(v, str) and re.fullmatch(r"[0-9]+", v) else v)
    except ValueError:  # more digits than Python reads as a number
        return None


def gate_mark(v):
    """Whether a disposition marks a stream: the number 1 or true, nothing else ("1", "0" or 2 are no mark)."""
    return v is True or type(v) is int and v == 1


def gate_count(v, top=None):
    """v where it is a whole number from 0 to GATE_COUNT_MAX (to top, where given), else None."""
    if not isinstance(v, int) or isinstance(v, bool) or not 0 <= v <= (GATE_COUNT_MAX if top is None else top):
        return None
    return v


def window_of(w):
    """One entry of a picture's or a read's caption windows as every reader reads it: (window, sound). sound: it
    is a window — an object whose at is a number from 0 to 1, start and end numbers, end not before start,
    frames a whole number from 0, captions a boolean (null too, of one that decoded no frame; never true of
    one), and interlacedFrames and repeatFrames, where it gives them, whole numbers from 0 to frames; a read of
    the whole picture (whole true) at 0, its packets (packets) a whole number from frames, its leading pictures
    (leading), where it gives them, a whole number from 0 to wholeLeadingMax; keyframeBefore, where
    it gives it, a boolean (the packets from its seek show no keyframe between its first frame and its place).
    window: the window as
    a record keeps it; of an entry that is no window, a failed one (frames 0, captions false, at its fraction
    where it has one), never left out."""
    d = w if isinstance(w, dict) else {}
    at, start, end = gate_number(d.get("at")), gate_number(d.get("start")), gate_number(d.get("end"))
    frames, captions = gate_count(d.get("frames")), d.get("captions")
    counts = {k: d[k] for k in ("interlacedFrames", "repeatFrames") if k in d}
    whole = {k: d[k] for k in ("whole", "packets", "leading") if k in d}
    keyed = {"keyframeBefore": True} if d.get("keyframeBefore") is True else {}
    sound = (isinstance(w, dict) and at is not None and 0 <= at <= 1 and start is not None and end is not None
             and end >= start and frames is not None
             and (isinstance(captions, bool) and not (frames == 0 and captions) or captions is None and frames == 0)
             and all(gate_count(v, frames) is not None for v in counts.values())
             and ("keyframeBefore" not in d or isinstance(d["keyframeBefore"], bool))
             and (not whole or whole.get("whole") is True and at == 0 and gate_count(whole.get("packets")) is not None
                  and whole["packets"] >= frames
                  and ("leading" not in whole or gate_count(whole["leading"], CAPTION_PLAN["wholeLeadingMax"]) is not None)))
    if not sound:
        a = at if at is not None and 0 <= at <= 1 else 0.0
        p = start if start is not None else 0.0
        return {"at": round(a, 3), "start": round(p, 3), "end": round(p, 3), "frames": 0, "captions": False}, False
    return ({"at": round(at, 3), "start": round(start, 3), "end": round(end, 3), "frames": frames,
             "captions": captions is True, **counts, **whole, **keyed}, True)


def caption_windows_of(windows):
    """The caption windows a manifest, a reading or a record gives, as a record keeps them (window_of), in their
    order, every entry: one that is no window is a failed one. None for anything that is no list."""
    return [window_of(w)[0] for w in windows] if isinstance(windows, list) else None


def windows_show(windows):
    """Whether a window of windows (as given) is one that decoded frames and shows captions."""
    return isinstance(windows, list) and any(s and w["captions"] for w, s in map(window_of, windows))


def gate_seconds(v):
    """A time or a length as ffprobe gives one ('12.345000') or a record keeps one (a number), as seconds, or
    None."""
    if isinstance(v, bool):
        return None
    try:
        t = float(v)
    except (TypeError, ValueError, OverflowError):
        return None
    return t if t == t and abs(t) != float("inf") else None


def frame_step_of(stream):
    """One over the frame rate of a probe's picture stream (the plan's frameStep), in seconds: its avg_frame_rate,
    or its r_frame_rate only where avg_frame_rate is exactly "0/0", each a ratio 'num/den' of digits alone (no
    space, sign or point). None - no plan - where the rate it takes is no such ratio, or below minRate frames a
    second (one a second, 0/1 among them: a slower one would stretch the tolerance past any window). An
    avg_frame_rate that is missing or no ratio gives none, and so does a slow one: r_frame_rate stands in for
    "0/0" alone."""
    ratio = lambda v: re.fullmatch(r"([0-9]+)/([0-9]+)", v) if isinstance(v, str) else None
    avg = gate_dict(stream).get("avg_frame_rate")
    m = ratio(gate_dict(stream).get("r_frame_rate")) if avg == "0/0" else ratio(avg)
    try:
        num, den = (int(m.group(1)), int(m.group(2))) if m else (0, 0)
        step = den / num if num > 0 and den > 0 else None
    except (ValueError, OverflowError):  # digits past what a number holds, or a step too large for a float
        return None
    return step if step is not None and 0 < step <= 1 / CAPTION_PLAN["minRate"] else None


def sha256_told(told, key="sha256"):
    """The sha256 a record names by key, None where it gives none that can be one."""
    value = gate_dict(told).get(key)
    return value if isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value) else None


def file_told(read):
    """(size, qh1) of the file a scan or a read-through read ({sizeBytes, qh1}), each None where it gives none a file
    can have."""
    return gate_count(gate_dict(read).get("sizeBytes")), sha256_told(read, "qh1")


def file_recorded(file):
    """(size, qh1) of the file block of a source record (file: {sizeBytes, fixity: {qh1}}), each None where it gives none
    a file can have. A qh1 anywhere else in it is none: a source record's fixity says it."""
    return gate_count(gate_dict(file).get("sizeBytes")), sha256_told(gate_dict(file).get("fixity"), "qh1")


def frame_counts(st):
    """Every count of its frames a probe's stream is given - nb_frames, a tag that starts NUMBER_OF_FRAMES, in any
    case -, each a whole number in digits alone (gate_digits), None where one is there but can't be read."""
    return ([gate_digits(st["nb_frames"])] if "nb_frames" in st else []) \
        + [gate_digits(v) for k, v in gate_dict(st.get("tags")).items() if str(k).lower().startswith("number_of_frames")]


def plan_of(probe, duration_ms=None, file=None):
    """The plan's span of the picture of a stored probe, as the gate knows it without reading: {start, end, told, step,
    codec, index, file, sha256, pictures}, told whether its own tag gave the end (picture_ends), codec its picture's
    codec_name, index its stream's, file the size and the qh1 of the
    record's file (its file block, file: file_recorded), sha256 what its fixity gives for one, in a list, empty where
    it gives none, and pictures how many pictures the container says it holds - the
    most any of its counts says (frame_counts), 0 where it gives none, None where one of them can't be read -, what a
    scan of its packets (scan_tells_none) and a read-through of its frames (frames_proven) are held to; start its picture's start_time (the format's where the picture gives none), end that plus its duration -
    where the picture gives none, the record's container.durationMs (duration_ms), and the format's duration
    only where the record gives none; or the end its own tag gives it, where the sound of a Matroska file runs on after
    it (picture_ends) -, step its frame step (frame_step_of); its picture the probe's film
    (film_of). None where the probe is no probe, has no film or more than one, or gives no start, length or
    frame rate: where the probe states no rate there is no plan,
    and no reader measures one of its own, which the gate could not check."""
    if not isinstance(probe, dict) or not isinstance(probe.get("streams"), list):
        return None
    fmt = gate_dict(probe.get("format"))
    picture = film_of(probe)
    if picture is None:
        return None
    start = gate_seconds(picture.get("start_time"))
    if start is None:
        start = gate_seconds(fmt.get("start_time"))
    length = gate_seconds(picture.get("duration"))
    if length is None or length <= 0:
        ms = gate_number(duration_ms)
        length = ms / 1000 if ms is not None and ms > 0 else gate_seconds(fmt.get("duration"))
    step = frame_step_of(picture)
    if start is None or length is None or length <= 0 or step is None:
        return None
    end = start + length
    told = picture_ends(probe, picture, end, step)
    counts = frame_counts(picture)
    return {"start": start, "end": end if told is None else told, "told": told is not None, "step": step,
            "codec": picture.get("codec_name"), "index": gate_count(picture.get("index")), "file": file_recorded(file),
            "sha256": [v for k, v in gate_dict(gate_dict(file).get("fixity")).items() if k == "sha256"],
            "pictures": None if None in counts else max(counts, default=0)}


def tag_end(st):
    """The end Matroska's tags give a stream of a probe, in seconds from the start of the file: the longest of its tags
    that start DURATION, each a time h:mm:ss.f as a text; None where it has none, or one that is no such time."""
    ends = []
    for k, v in gate_dict(st.get("tags")).items():
        if str(k).upper().startswith("DURATION"):
            m = re.fullmatch(r"([0-9]{1,6}):([0-5][0-9]):([0-5][0-9](?:\.[0-9]{1,12})?)", v) if isinstance(v, str) else None
            ends.append(int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3)) if m else None)
    return None if None in ends else max(ends, default=None)


def picture_ends(probe, picture, end, step):
    """Where the picture of a Matroska file ends whose sound runs on after it, in seconds, or None where that isn't told
    and the picture ends where the file does (end, seconds; the plan's soundTail): Matroska gives a stream no
    duration, so the file's is all a probe says of it but for a tag. The picture has no duration of its own, its tags
    say that it ends before the file, by more than the tolerance (caption_tolerance: within it the file's end does as
    well, and a tag that is short would be one more tolerance a package may lack) and by soundTail's maxS at most, and a
    sound's own tag says that it is the sound that ends there, within the tolerance. That the picture does end where the
    tag says, the reads of the file bear out: the scan of every packet ends within one frame step of it
    (scan_tells_none), the read-through of every frame and the windows are held to the plan's end, and a file cut off, or
    one with a hole in it, holds less than its tags say."""
    if gate_dict(probe.get("format")).get("format_name") != CONTAINERS[0] or gate_seconds(picture.get("duration")) is not None:
        return None
    told, slack = tag_end(picture), caption_tolerance({"step": step})
    if told is None or told <= 0 or not slack < end - told <= CAPTION_PLAN["soundTail"]["maxS"]:
        return None
    sounds = [tag_end(x) for x in probe["streams"] if isinstance(x, dict) and x.get("codec_type") == "audio"]
    return told if any(x is not None and abs(x - end) <= slack for x in sounds) else None


def film_of(probe):
    """The film of a probe: its one video stream that is no cover by the closed lists' rule (attached_picture:
    the attachment marks, an image, no length of its own), wherever a cover lies among its streams; None where
    there is none, or where two streams could each be it."""
    films = [x for x in gate_list(gate_dict(probe).get("streams")) if isinstance(x, dict)
             and x.get("codec_type") == "video" and not attached_picture(x)]
    return films[0] if len(films) == 1 else None


def caption_tolerance(plan):
    """How far a read's span may lie from the plan's, at either end, and a window's first frame after its place:
    the plan's endTolerance, a frame step and 0.5 s."""
    t = CAPTION_PLAN["endTolerance"]
    return t["frameSteps"] * plan["step"] + t["s"]


def window_lands(start, place, gop, plan, keyed=False):
    """Whether a window whose first frame is at start lies at its place (seconds) by the plan's slack
    (placeSlack): within max(10 s, gop + 0.5 s) of it, before or after; or up to 30 s before it where the packets
    from its seek show no keyframe between its first frame and its place (keyed, its keyframeBefore). Of a gop
    of 0 - fewer than two keyframes listed - only at its own place, within the tolerance (caption_tolerance)."""
    if not gop:
        return abs(start - place) <= caption_tolerance(plan)
    slack = CAPTION_PLAN["placeSlack"]
    return abs(start - place) <= max(slack["s"], gop + slack["gopPlus"]) \
        or keyed is True and place - slack["backS"] <= start <= place


def plan_places(plan):
    """Where the plan's windows lie on the plan's span (plan_of), in seconds, one for each of CAPTION_WINDOWS:
    the start at the start itself, never capped by the tail; each other at start + at x (end - start), at most
    CAPTION_TAIL_S short of the end and never before the start."""
    start, end = plan["start"], plan["end"]
    return [start if at == 0 else max(start, min(start + at * (end - start), end - CAPTION_TAIL_S))
            for at in CAPTION_WINDOWS]


def plan_short(plan, gop):
    """Whether the plan's windows can't be read on frames of their own: two of its places (plan_places) lie
    closer than a window reaches, its packets at the frame step from a keyframe up to gop before its place, and
    0.5 s (the plan's shortReach). Such a picture is read whole."""
    r = CAPTION_PLAN["shortReach"]
    reach = r["packets"] * plan["step"] + (gop if r["gop"] else 0.0) + r["s"]
    places = sorted(plan_places(plan))
    return any(b - a < reach for a, b in zip(places, places[1:]))


def frames_complete(read):
    """Whether a read that decoded frames of a stream's packets decoded all of it, by the plan (wholeComplete), the one
    range every read of a whole picture is held to, a caption read's and a read-through's of its fields alike: at least
    every packet but the stream's own leading pictures (leading: the packets before its first keyframe in decode order
    and the first gop's packets timed before it, at most wholeLeadingMax) and no more than its packets - a decoder that
    outputs the leading pictures too is complete as well. One that gives no leading is not complete."""
    frames, packets = gate_count(read.get("frames")), gate_count(read.get("packets"))
    leading = gate_count(read.get("leading"), CAPTION_PLAN["wholeLeadingMax"])
    return None not in (frames, packets, leading) and frames > 0 and packets - leading <= frames <= packets


def whole_complete(w):
    """Whether a read of the whole picture (a window as window_of keeps it) is complete by the plan (frames_complete)."""
    return frames_complete(w)


def caption_read_of(picture):
    """A record's picture's caption read, as read_tells_none reads one: its windows (captionWindows), the span
    the read measured (captionSpan), the gop it found (captionGop), the file its windows were read of
    (captionSizeBytes, captionQh1) and the scan of its packets (captionScan)."""
    picture = gate_dict(picture)
    return {"windows": picture.get("captionWindows"), "span": picture.get("captionSpan"), "gop": picture.get("captionGop"),
            "sizeBytes": picture.get("captionSizeBytes"), "qh1": picture.get("captionQh1"), "scan": picture.get("captionScan")}


def windows_tell_none(read, plan):
    """Whether the windows of a read (a record's picture's, caption_read_of, or a deletion's captionsRead: {windows,
    span, gop}) show no closed captions, all of them read - what a read needs to tell none, and not enough alone:
    windows are samples (read_tells_none) -, by the plan (CAPTION_PLAN) over the plan's span the gate
    knows (plan_of): every entry of its windows is a window and none shows captions; the span it measured is the
    plan's within the tolerance at either end (caption_tolerance); its gop a number from 0 (0 where it gives
    none) to the run CAPTION_GOP_PACKETS packets take at the frame step; and its windows are the plan's six - one at each of CAPTION_WINDOWS, each of at least
    CAPTION_MIN_FRAMES frames (half its CAPTION_PACKETS packets, and 24 at least), its first frame at its place
    (plan_places) by the plan's slack (window_lands), their spans, in the order of their places, disjoint
    and rising, of a picture whose places are not too close (plan_short) -, or the one read of the whole picture
    that is complete (whole_complete: every packet decoded but the stream's own leading pictures), of packets
    enough at the frame step to cover the plan's span within the tolerance, over that span within the tolerance.
    Anything else - no plan, a failed or malformed window, one too few (a read of five, without the start), one
    of fewer frames than that, elsewhere than its place, two on the same frames, six of a picture too
    short for them, a span that is not the plan's, a whole read that missed a packet or gives no leading - is not
    known: of a gop of 0 none that overlap or don't start at their places."""
    if plan is None or not isinstance(read, dict):
        return False
    windows = read.get("windows")
    if not isinstance(windows, list) or not windows:
        return False
    checked = [window_of(w) for w in windows]
    if not all(s for _, s in checked):
        return False
    ws = sorted((w for w, _ in checked), key=lambda w: w["at"])
    if any(w["captions"] for w in ws):
        return False
    tol = caption_tolerance(plan)
    span = gate_dict(read.get("span"))
    first, last = gate_number(span.get("start")), gate_number(span.get("end"))
    if first is None or last is None or abs(first - plan["start"]) > tol or abs(last - plan["end"]) > tol:
        return False
    gop = 0.0 if read.get("gop") is None else gate_number(read.get("gop"))
    if gop is None or gop < 0 or gop > CAPTION_GOP_PACKETS * plan["step"]:
        return False
    if any(w.get("whole") for w in ws):
        w = ws[0]
        return (len(ws) == 1 and whole_complete(w) and w["packets"] * plan["step"] >= plan["end"] - plan["start"] - tol
                and abs(w["start"] - plan["start"]) <= tol and abs(w["end"] - plan["end"]) <= tol)
    if plan_short(plan, gop) or len(ws) != len(CAPTION_WINDOWS):
        return False
    for w, at, place in zip(ws, CAPTION_WINDOWS, plan_places(plan)):
        if abs(w["at"] - at) > 1e-3 or w["frames"] < CAPTION_MIN_FRAMES \
                or not window_lands(w["start"], place, gop, plan, w.get("keyframeBefore")):
            return False
    return all(b["start"] >= a["end"] and b["start"] > a["start"] for a, b in zip(ws, ws[1:]))


def windows_tell(read, plan):
    """Whether the windows of a read (windows_tell_none's) count for the gate: they tell none by the plan
    (windows_tell_none), name the file they were read of, by its size and its qh1 (sizeBytes, qh1: file_told), both
    the record's (the plan's file), and count the interlaced frames of each of them (interlacedFrames; 0 is a count).
    Windows that name no file, as every one read before 2026-12-23, tell nothing: what they show none of may be another
    file's. Nor do windows one of which leaves the count out: its frames may be fields, and it doesn't say."""
    return windows_tell_none(read, plan) and None not in plan["file"] and file_told(read) == plan["file"] \
        and all("interlacedFrames" in w for w in read["windows"])


# What a scan of every packet says, and nothing else: one that says more is one the gate doesn't know how to read.
SCAN_KEYS = ("form", "codec", "complete", "packets", "span", "captions", "hdr10plus", "sizeBytes", "qh1", "sha256", "endsAt", "chapters", "firstFrame", "subtitles", "starts")
FRAME_WORDS = ("primaries", "transfer", "matrix")  # beside sideData: what a scan's firstFrame says, and nothing else


def frame_told(frame):
    """Whether what a scan says of its first frame (firstFrame) can be read: its three colours, a text or null each, and the types of its
    side data, a list of texts."""
    return isinstance(frame, dict) and set(frame) == {*FRAME_WORDS, "sideData"} and all(frame[k] is None or isinstance(frame[k], str) for k in FRAME_WORDS) \
        and isinstance(frame["sideData"], list) and all(isinstance(x, str) for x in frame["sideData"])


def events_told(subtitles):
    """Whether what a scan says of the subtitle streams of its file (subtitles) can be read: a list of {index, events}, each stream once,
    events how many of its packets hold a line or a picture, null where its container doesn't tell."""
    return isinstance(subtitles, list) and all(isinstance(x, dict) and set(x) == {"index", "events"} and gate_count(x["index"]) is not None and (
        x["events"] is None or gate_count(x["events"]) is not None) for x in subtitles) and len({x["index"] for x in subtitles}) == len(subtitles)


def times_told(starts):
    """Whether what a scan says of when the picture and the sounds of its file start (starts) can be read: a list of {index, at, priming}, each
    stream once, at a number of seconds and priming one from 0, how long the samples are its codec put in front, each null where nothing tells it."""
    return isinstance(starts, list) and all(isinstance(x, dict) and set(x) == {"index", "at", "priming"} and gate_count(x["index"]) is not None
                                            and all(x[k] is None or gate_number(x[k]) is not None for k in ("at", "priming"))
                                            and (x["priming"] is None or x["priming"] >= 0) for x in starts) \
        and len({x["index"] for x in starts}) == len(starts)


def scan_of(scan):
    """A scan of every packet of a picture (the plan's scan: a record's captionScan, or scan of a deletion's
    captionsRead) where it can be read as one, else None: an object of SCAN_KEYS alone whose form is a whole number
    from 1, codec a text, complete and captions booleans and, where it is complete, packets a whole number from 0,
    span {start, end}, numbers, end not before start, sizeBytes and qh1 those of the file it read (file_told), and from
    form 2 on hdr10plus a boolean and sha256 that of the whole file (sha256_told), and from form 5 on subtitles and
    starts; endsAt and chapters, where they are given, each a whole number from 0, and firstFrame, subtitles and starts,
    too, ones that can be read (frame_told, events_told, times_told)."""
    if not isinstance(scan, dict) or not gate_count(scan.get("form")) or not isinstance(scan.get("codec"), str) \
            or not isinstance(scan.get("complete"), bool) or not isinstance(scan.get("captions"), bool) \
            or any(k not in SCAN_KEYS for k in scan) or any(k in scan and gate_count(scan[k]) is None for k in ("endsAt", "chapters")) \
            or "firstFrame" in scan and not frame_told(scan["firstFrame"]) or "subtitles" in scan and not events_told(scan["subtitles"]) \
            or "starts" in scan and not times_told(scan["starts"]):
        return None
    if scan["complete"]:
        span = gate_dict(scan.get("span"))
        start, end = gate_number(span.get("start")), gate_number(span.get("end"))
        if gate_count(scan.get("packets")) is None or start is None or end is None or end < start \
                or None in file_told(scan) or scan["form"] >= 2 and not (
                    isinstance(scan.get("hdr10plus"), bool) and sha256_told(scan)) or scan["form"] >= 5 and not ("subtitles" in scan and "starts" in scan):
            return None
    return scan


def scan_shows(scan):
    """Whether a scan (as given, whatever else of it can be read) says a packet carries a caption signature: enough
    on its own, however far it came."""
    return isinstance(scan, dict) and scan.get("captions") is True


def scan_tells_none(scan, plan):
    """Whether a scan tells that no packet of its picture carries a caption signature, by the plan (its scan, none)
    over the plan's span the gate knows (plan_of): it can be read as one (scan_of), is of the plan's form, read the
    file the record describes - the size and the qh1 it took of the file it read are both the record's, and so is its
    sha256 where the record gives one -, and nothing of that file lies past what it read or beside it (endsAt, contents_end,
    is the file's size: a film put behind the first is in no packet of it), was read as the codec the stored probe gives its picture, one whose signature the plan knows (codecs), to its end
    (complete), found none, and its own counts bear the end out: as many packets at least as the container says it
    holds pictures (the plan's pictures), and enough at the frame step to cover the plan's span, and a span that is the
    plan's, within the tolerance at either end (caption_tolerance). No scan, one
    cut short, of another form or of a codec the plan knows no signature of is not known."""
    scan = scan_of(scan)
    if plan is None or scan is None or scan["complete"] is not True or scan["captions"] is not False \
            or scan["form"] != CAPTION_SCAN["form"] or scan["codec"] not in CAPTION_SCAN["codecs"] \
            or scan["codec"] != plan["codec"] or None in plan["file"] or file_told(scan) != plan["file"] \
            or any(x != sha256_told(scan) for x in plan["sha256"]) or gate_count(scan.get("endsAt")) != plan["file"][0] \
            or plan["pictures"] is None or scan["packets"] < plan["pictures"]:
        return False
    tol = caption_tolerance(plan)
    # an end the picture's own tag gave is not the file's: every packet read has to end there, but for its rounding
    at_end = CAPTION_PLAN["soundTail"]["frameSteps"] * plan["step"] + 0.001 if plan["told"] else tol
    return (scan["packets"] * plan["step"] >= plan["end"] - plan["start"] - tol
            and abs(scan["span"]["start"] - plan["start"]) <= tol and abs(scan["span"]["end"] - plan["end"]) <= at_end)


def scan_outdated(scan):
    """Whether a scan is one of an older form than the plan's (its scan, form) that found none: it looked for less than
    the plan does now, so it is read as no scan at all, and a new read may say what it could not. One that found a
    signature found it, whatever its form, and one of a newer form is not this reader's to put aside."""
    scan = scan_of(scan)
    return scan is not None and scan["form"] < CAPTION_SCAN["form"] and scan["captions"] is False


def read_shows(read):
    """Whether a read (a record's picture's, caption_read_of, or a deletion's captionsRead) shows closed captions: a
    window of it does (windows_show), or its scan (scan_shows)."""
    return isinstance(read, dict) and (windows_show(read.get("windows")) or scan_shows(read.get("scan")))


def read_tells_none(read, plan):
    """Whether a read tells that its picture carries no closed captions, the one answer by which the gate may let an
    original go: its windows show none, all of them read, of the record's own file (windows_tell), AND a scan of every
    packet of the picture tells none (scan_tells_none). Windows alone, six or the whole picture decoded, are not known."""
    return windows_tell(read, plan) and scan_tells_none(read.get("scan"), plan)


def read_unclear(read, plan):
    """Whether a read was made and does not say clearly that its picture carries no closed captions: it is no
    object, its windows don't tell none of the record's file (windows_tell), or it carries a scan, null too, that doesn't
    (scan_tells_none: one cut short, of another file, codec or form, too short). One of windows alone that tell none
    says less, not otherwise, and so does one whose scan counts as none (scan_outdated)."""
    return not isinstance(read, dict) or not windows_tell(read, plan) \
        or "scan" in read and not scan_outdated(read["scan"]) and not scan_tells_none(read["scan"], plan)


def windows_count_fields(windows):
    """Whether windows (as given) put their picture in fields: a window counted interlaced frames, or says a
    count it can't be read for (no whole number from 0 to its frames, or one of an entry that is no window);
    one that is no list, of a read that has no windows, too."""
    if not isinstance(windows, list):
        return True
    for w in windows:
        if not isinstance(w, dict):
            continue
        frames = gate_count(w.get("frames"))
        for key in ("interlacedFrames", "repeatFrames"):
            if key in w and gate_count(w[key], frames) is None:
                return True
        if gate_count(w.get("interlacedFrames"), frames):
            return True
    return False


def picture_of(streams):
    """The picture of a record's streams: its first video stream that is no attached picture, or None."""
    return next((x for x in gate_list(streams) if isinstance(x, dict) and x.get("type") == "video"
                 and not gate_dict(x.get("dispositions")).get("attachedPic")), None)


def captions_known(streams, off, plan):
    """Whether a source's essence knows its closed captions, of its record's streams, what of its file is off
    the closed lists (off) and the plan's span of its stored probe (plan_of): a stream that is closed captions
    of its own, or its picture's caption signature, says them; or its picture's caption windows, or the scan of its
    packets, show them (read_shows); or its picture's read tells none (read_tells_none: its windows and a scan of
    every packet of it, by the plan), of a file on the lists (off empty), of the codec its probe gives, and with no
    captionSignature that says otherwise. A record of windows alone, as every one written before record logic 12
    is, whatever its captionSignature false says, is not known."""
    picture = picture_of(streams) or {}
    if any(x.get("closedCaptions") is True for x in gate_list(streams) if isinstance(x, dict)
           and x.get("type") in ("subtitle", "data")) or picture.get("captionSignature") is True:
        return True
    read = caption_read_of(picture)
    if read_shows(read):
        return True
    return (read_tells_none(read, plan) and not off and picture.get("codec") == plan["codec"]
            and ("captionSignature" not in picture or picture["captionSignature"] is False))


def field_order_word(order):
    """A field order as in_fields reads it: as written, and unknown where none is given."""
    return order if isinstance(order, str) and order else "unknown"


def read_through(verified):
    """Whether a scan's read-through of the whole title (verified) bore out whole frames and read all of it: ok
    and complete true, and its counts adding up as a whole caption read's do (frames_complete): it decoded every packet
    of the stream but, at most, its leading pictures. One without leading (a scan from before that rule), or without
    packets, is never complete."""
    return isinstance(verified, dict) and verified.get("ok") is True and verified.get("complete") is True \
        and frames_complete(verified)


# What the values of a scan have to be for it to prove that an original has no fields (frames_proven), beside those that
# have to be 0. Each value's one meaning is written in library/v2/package.schema.json (scan), with these limits, and form
# is the number of those meanings: a writer that measures otherwise writes another. The schema says when a frame combs
# (verified); the limits are those the transcoder's own sample and read-through take, but for determinedShare and
# windowEdges, which are the gate's:
#   combedFrames, combedShare, combedRun  frames that comb, each alone, a misreading of fine detail: at most 2, or 0.2 %
#                      of the frames determined, never two in a row - woven fields come in runs;
#   repeatShare        frames one of whose fields is the one before's: at most 0.5 % of them; a pulldown repeats one in
#                      every 5 or 12;
#   blindRun           a stretch, not black, of which no frame was determined, so nobody judged it: under 50 frames;
#   determinedShare    of all frames, those determined: half at least - video of little motion, most of whose frames
#                      can't be told, looks whole in the few that can;
#   windows, windowFrames  the sample: five windows at most, of 200 frames each;
#   windowCombed       a window is whole where fewer than 10 of its frames comb, as they are and after the field matching:
#                      so in the whole sample at most 9 for each of the five windows do, 45, either way. The same holds
#                      of the frames that repeat a field: whole frames repeat none, but for a misreading here and there,
#                      a 3:2 pulldown repeats 80 in a window and the slowest, one field in every 12 frames, 16: fewer than
#                      10 are no pulldown. These caps are of the sample alone, whatever the length of the title: a share
#                      of a long one is more than its whole sample;
#   windowEdges        a window of the sample has a first and a last frame judged without a neighbour: so many frames
#                      a window may comb in the sample, or repeat a field, beyond what the read-through of them all saw.
FIELDS_PROOF = {"form": 1, "combedFrames": 2, "combedShare": 0.002, "combedRun": 1, "repeatShare": 0.005, "blindRun": 49,
                "determinedShare": 0.5, "windows": 5, "windowFrames": 200, "windowCombed": 9, "windowEdges": 2}
# How far two frame rates may lie apart and be one, as a share: 23.976 is 24000/1001, 24 is not.
RATE_SLACK = 1e-4
# The filters a picture of whole frames may have gone through: none (null), or the mark that its frames are whole, which
# changes no picture.
FIELDS_FILTERS = ("setfield=prog",)


def proof_values(scan):
    """What the values of a scan that found progressive say of whole frames, {name: True, False or None}: True, it is
    given and agrees, by the meaning and the limit package.schema.json gives it (FIELDS_PROOF); False, it is given and
    says otherwise, or can't be read; None, it isn't given, or is of another form of these meanings. A value that says
    nothing of fields where frames are whole (offCadence and the 3:2 blocks, of every such frame; matchedDetermined and
    matchedRun, which matchedCombed says enough of) is here only where it can't be what it is said to be: a block on a
    3:2 cadence repeats a field, so a sample has no more of those blocks than of the frames that repeat one. Which file
    and which stream were read, and how far, is frames_proven's to hold to the original."""
    v, i = gate_dict(scan.get("verified")), scan.get("idet")
    out = {}

    def word(name, doc, key, good):
        out[name] = None if doc.get(key) is None else doc[key] == good

    def none(name, doc, key, also=()):
        out[name] = None if key not in doc else doc[key] is None or doc[key] in also

    def count(name, good=lambda n: n == 0, doc=v):
        n = gate_count(doc.get(name))
        out[name] = None if name not in doc else n is not None and good(n)
        return n

    word("judgedBy", scan, "judgedBy", "pictures")
    word("fieldOrder", scan, "fieldOrder", WHOLE_FRAMES)
    none("order", scan, "order")
    none("orderBy", scan, "orderBy")
    out["orderSeen"] = None if scan.get("orderSeen") is None else scan["orderSeen"] is False
    none("filter", scan, "filter", FIELDS_FILTERS)
    out["form"] = None if gate_count(v.get("form")) != FIELDS_PROOF["form"] else True
    none("why", v, "why")
    word("sampleFound", v, "sampleFound", WHOLE_FRAMES)
    word("sampleDone", v, "sampleDone", scan.get("done"))
    frames = gate_count(v.get("frames")) or 0
    for name in ("chunksInFields", "otherOrder", "matchedUnsure", "droppedDistinct", "uncertainCycles", "seen",
                 "interlacedFrames"):
        count(name)
    count("blindRun", lambda n: n <= FIELDS_PROOF["blindRun"])
    repeats = count("repeats", lambda n: n <= FIELDS_PROOF["repeatShare"] * frames)
    seen = count("determined", lambda n: FIELDS_PROOF["determinedShare"] * frames <= n <= frames)
    few = max(FIELDS_PROOF["combedFrames"], FIELDS_PROOF["combedShare"] * (frames if seen is None else seen))
    combed = count("combedOut", lambda n: n <= min(few, frames))
    count("combedOutRun", lambda n: n <= FIELDS_PROOF["combedRun"] and (combed is None or (n == 0) == (combed == 0)))
    if "offCadence" in v and gate_count(v["offCadence"], frames // 5) is None:
        out["offCadence"] = False
    if i is None:
        out["idet"] = None if "idet" not in scan else False
        return out
    if not isinstance(i, dict):
        out["idet"] = False
        return out
    told = {k: gate_count(i.get(k)) for k in ("frames", "tff", "bff", "progressive", "undetermined", "repeatedTop",
                                              "repeatedBottom", "matchedCombed")}
    windows = gate_dict(i.get("windows"))
    kinds = {k: gate_count(windows.get(k)) for k in ("film", "video", "whole", "unsure", "detail")}
    if any(k in i and n is None for k, n in told.items()) or any(k in windows and n is None for k, n in kinds.items()) \
            or "windows" in i and not isinstance(i["windows"], dict) \
            or any(k in i and gate_count(i[k]) is None for k in ("matchedDetermined", "matchedRun", "cadenceBlocks",
                                                                 "otherBlocks", "blindBlocks")) \
            or any(kinds[k] for k in ("film", "video", "unsure", "detail")):
        out["idet"] = False
        return out
    edges = FIELDS_PROOF["windowEdges"] * (kinds["whole"] or 0)
    cap = FIELDS_PROOF["windows"] * FIELDS_PROOF["windowCombed"]
    again = (told["repeatedTop"] or 0) + (told["repeatedBottom"] or 0)
    more = (told["tff"] or 0) + (told["bff"] or 0) > min(cap, (few if combed is None else combed) + edges) \
        or again > min(cap, (FIELDS_PROOF["repeatShare"] * frames if repeats is None else repeats) + edges) \
        or (told["matchedCombed"] or 0) > cap or (gate_count(i.get("cadenceBlocks")) or 0) > again \
        or (told["frames"] or 0) > FIELDS_PROOF["windows"] * FIELDS_PROOF["windowFrames"] \
        or (kinds["whole"] or 0) > FIELDS_PROOF["windows"]
    if None in told.values() or None in kinds.values():
        out["idet"] = False if more else None
        return out
    out["idet"] = not more and kinds["whole"] > 0 and told["frames"] > 0 \
        and told["frames"] == told["tff"] + told["bff"] + told["progressive"] + told["undetermined"]
    return out


def scan_against(pkg):
    """Why the scan of the package record pkg, which lets its title's originals go by scan_holds, keeps them all the
    same, or None: one of its values says otherwise than that the title is whole frames, or can't be read
    (proof_values). A value that isn't given says nothing: such a scan is no proof (frames_proven), and holds nothing."""
    if not isinstance(pkg, dict) or not isinstance(pkg.get("scan"), dict) or scan_holds(pkg) is not None:
        return None
    against = [k for k, good in proof_values(pkg["scan"]).items() if good is False]
    return "the scan of a package of the title found progressive, and says otherwise itself: " + ", ".join(against) \
        if against else None


def scan_holds(pkg):
    """Why the scan of the package record pkg keeps its title's originals in fields, or None where the package has
    none, which proves nothing (frames_proven), or where it says no fields: one whose found is exactly progressive,
    whose read-through of the whole title is ok and complete (read_through), whose done is progressive or none,
    and whose own counts don't say otherwise: its read-through counted no chunk in fields (chunksInFields), and
    its examination (idet), where it gives one, no more top- and bottom-field pictures than whole frames. A record
    that is no object, a scan that is no object, any other found (unknown, blank, not text, a word not known here,
    progressive without its read-through, or with counts that say fields, or counts that can't be read) and any
    other done keep them."""
    if not isinstance(pkg, dict):
        return "a package record of the title can't be read"
    scan = pkg.get("scan")
    if scan is None:
        return None
    if not isinstance(scan, dict):
        return "the scan of a package of the title is no object"
    found, done, verified = scan.get("found"), scan.get("done"), scan.get("verified")
    if found != WHOLE_FRAMES:
        return f"the scan of a package of the title found {found!r}"
    if not read_through(verified):
        return "the scan of a package of the title found progressive without its whole title read through"
    if done not in ("progressive", "none"):
        return f"the scan of a package of the title says {done!r} was done"
    fields_seen = gate_count(verified.get("chunksInFields", 0))
    idet = scan.get("idet")
    if fields_seen is None or fields_seen > 0:
        return "the scan of a package of the title found progressive, but its read-through counted chunks in fields"
    if idet is not None:
        counts = {k: gate_count(idet.get(k, 0)) if isinstance(idet, dict) else None
                  for k in ("tff", "bff", "progressive")}
        if None in counts.values() or counts["tff"] + counts["bff"] > counts["progressive"]:
            return ("the scan of a package of the title found progressive, but its examination counted more fields "
                    "than frames")
    return None


def in_fields(sources, packages=(), probes=(), reads=()):
    """Why the originals of a version are in fields as the deletion gate reads it, widely, or None where nothing
    says so. sources are their source records, probes the probes kept of them (ffprobe.json), packages the
    package records of every version of the title, of other sources too, and reads the reads their deletion
    events carry (captionsRead). In fields: a record marked so (its essence's interlaced); a picture of a record,
    or a video stream of a probe that is no cover by the closed lists' rule (attached_picture), whose field
    order is not exactly progressive (tt, bb, tb, bt, unknown, a word written
    otherwise, none given, since ffprobe's JSON leaves an unknown one out); a caption window of a picture or of
    a read that counted interlaced frames, or a count that can't be read (windows_count_fields); a read that is
    no object or has no windows; or the scan of any package of the title that doesn't let it go (scan_holds).
    None is no proof that there are no fields: windows are samples, and a package without a scan says nothing; what
    proves it is asked beside this (frames_proven, held_since). No word of what a scan says was done lets an original go."""
    for s in sources:
        if not isinstance(s, dict):
            return "a source record of it can't be read"
        if gate_dict(s.get("essence")).get("interlaced") is True:
            return "its record is marked interlaced"
        for x in gate_list(s.get("streams")):
            if isinstance(x, dict) and x.get("type") == "video" and not gate_dict(x.get("dispositions")).get("attachedPic"):
                if field_order_word(x.get("fieldOrder")) != WHOLE_FRAMES:
                    return f"its record's field order is {field_order_word(x.get('fieldOrder'))!r}"
                if "captionWindows" in x and windows_count_fields(x.get("captionWindows")):
                    return "a caption window of its picture counted interlaced frames, or a count it can't be read for"
    for p in probes:
        for x in gate_list(gate_dict(p).get("streams")):
            if isinstance(x, dict) and x.get("codec_type") == "video" and not attached_picture(x):
                if field_order_word(x.get("field_order")) != WHOLE_FRAMES:
                    return f"its probe's field order is {field_order_word(x.get('field_order'))!r}"
    for r in reads:
        if not isinstance(r, dict) or windows_count_fields(r.get("windows")):
            return "the read its deletion carries counted interlaced frames, or can't be read"
    for pkg in packages:
        why = scan_holds(pkg)
        if why:
            return why
    return None


def caption_stream(s):
    """Whether the probe's stream s is closed captions of its own (CAPTION_CODECS, CAPTION_TAGS), whatever its
    kind."""
    return str(s.get("codec_name") or "").lower() in CAPTION_CODECS \
        or str(s.get("codec_tag_string") or "").lower() in CAPTION_TAGS


def attached_picture(st):
    """Whether a video stream of a probe is a cover, a still picture the container holds as an attached file, as the
    analyzer reads it - all of these: marked as one (the attached_pic disposition, the number 1 or true:
    gate_mark; or Matroska's filename and mimetype tags, both); an image of a cover's codec (COVER_CODECS: JPEG,
    PNG, BMP), its mimetype, where it has one, image/*, and without one the attached_pic disposition (an MP4
    cover); and of no length of its own: every count of its frames it is given (nb_frames, a tag that starts
    NUMBER_OF_FRAMES) a whole number in digits alone (gate_digits) and none above one - a count that is there but
    can't be read is no cover's -, and no tag that starts DURATION (the duration ffprobe gives a stream is the
    file's where the container gives none, so it is no mark). A stream of any other codec - a webp image among
    them - is a video stream, whatever its marks say. Tags are read without case; two keys that differ only by it
    and disagree are there, and make it no image, so no cover."""
    raw = gate_dict(st.get("tags"))
    tags = {str(k).lower(): v for k, v in raw.items()}
    clash = any(tags[str(k).lower()] != v for k, v in raw.items())
    pic = gate_mark(gate_dict(st.get("disposition")).get("attached_pic"))
    marked = pic or ("filename" in tags and "mimetype" in tags)
    mime = str(tags.get("mimetype") or "").strip().lower()
    image = not clash and st.get("codec_name") in COVER_CODECS \
        and (mime.startswith("image/") if "mimetype" in tags else pic)
    one_frame = all(n is not None and n <= 1 for n in frame_counts(st))
    length = any(k.startswith("duration") for k in tags)
    return marked and image and one_frame and not length


def chapter_stream(st):
    """codec_type data, codec_name bin_data, codec_tag_string text, each exactly so."""
    return isinstance(st, dict) and st.get("codec_type") == "data" and st.get("codec_name") == CHAPTER_CODEC \
        and st.get("codec_tag_string") == CHAPTER_TAG


def chapter_track(st, probe):
    """Whether a data stream of a probe is the file's chapter track, and on the list: only where all of these
    hold in the stored probe: the container is the MP4 family (mov,mp4,m4a,3gp,3g2,mj2); the stream is
    codec_type data, codec_name bin_data, codec_tag_string text; the file has chapters; the stream's sample
    count (nb_frames, in digits alone) equals the number of chapters; and it is the file's only such stream. A
    probe that lacks the tag or the count, or gives either otherwise (TEXT, " 3", "+3"), leaves it off the list."""
    fmt = gate_dict(probe.get("format"))
    marks = len(gate_list(probe.get("chapters")))
    counted = gate_digits(st.get("nb_frames")) == marks
    return fmt.get("format_name") == CHAPTER_CONTAINER and chapter_stream(st) and marks > 0 and counted \
        and sum(1 for x in gate_list(probe.get("streams")) if chapter_stream(x)) == 1


def probe_shape(probe):
    """Why the probe kept of a source (ffprobe.json) can't be read as one, or None: it is no object, its format
    is no object, or its streams no list of objects, or none."""
    if not isinstance(probe, dict):
        return "its probe can't be read"
    if not isinstance(probe.get("format"), dict) or not isinstance(probe.get("streams"), list) \
            or not probe["streams"] or not all(isinstance(x, dict) for x in probe["streams"]):
        return "its probe is no probe: no format, or no list of streams"
    return None


def off_list(probe):
    """What of the file a probe describes is off the closed lists of how captions and fields are carried, in the
    analyzer's offList names and in the order the probe gives them: its container (container:<format_name>),
    each stream (stream:<codec_type>:<codec, else its tag, else none>), the count of its films
    (video-streams:<n>), each film's codec (codec:<codec_name>), its picture (picture:vbi-lines). Empty for a
    file on them."""
    probe = gate_dict(probe)
    off, films = [], []
    name = str(gate_dict(probe.get("format")).get("format_name") or "none")
    if name not in CONTAINERS:
        off.append(f"container:{name}")
    for st in gate_list(probe.get("streams")):
        if not isinstance(st, dict):
            continue
        kind, codec = str(st.get("codec_type") or "none"), str(st.get("codec_name") or "none")
        tag = str(st.get("codec_tag_string") or "").lower()
        if codec == "unknown":
            codec = "none"
        what = codec if codec != "none" or not tag or tag.startswith("[") else tag
        if codec in CAPTION_CODECS or tag in CAPTION_TAGS:
            continue
        if kind == "video":
            if not attached_picture(st):
                films.append(st)
        elif kind in ("audio", "attachment") or (kind == "subtitle" and codec in SUBTITLE_CODECS) \
                or (kind == "data" and (codec in DATA_CODECS or tag in DATA_TAGS or chapter_track(st, probe))):
            continue
        else:
            off.append(f"stream:{kind}:{what}")
    if len(films) > 1:
        off.append(f"video-streams:{len(films)}")
    for st in films:
        codec = str(st.get("codec_name") or "none")
        if codec not in VIDEO_CODECS and f"codec:{codec}" not in off:
            off.append(f"codec:{codec}")
    if any(st.get("height") in VBI_HEIGHTS for st in films):
        off.append("picture:vbi-lines")
    return off


def record_off_list(record):
    """What of the file a source record describes is off the closed lists: its offList, where it keeps one (a
    list of words; one of another shape can't be read: off), else as its container and streams say it — a data
    stream's tag, which a record does not keep, is no tag, and a video stream an attached picture by its
    disposition alone —, of a record written before record logic 11."""
    record = gate_dict(record)
    if "offList" in record:
        off = record["offList"]
        return list(off) if isinstance(off, list) and all(isinstance(x, str) and x for x in off) \
            else ["offList:unreadable"]
    name = gate_dict(record.get("container")).get("format") or "none"
    off = [] if name in CONTAINERS else [f"container:{name}"]
    films = []
    for x in gate_list(record.get("streams")):
        if not isinstance(x, dict):
            off.append("stream:unreadable")
            continue
        kind, codec = x.get("type") or "none", x.get("codec") or "none"
        if codec == "unknown":
            codec = "none"
        if codec in CAPTION_CODECS or (kind in ("subtitle", "data") and x.get("closedCaptions")):
            continue
        if kind == "video":
            if not gate_dict(x.get("dispositions")).get("attachedPic"):
                films.append(x)
        elif kind in ("audio", "attachment") or (kind == "subtitle" and codec in SUBTITLE_CODECS) \
                or (kind == "data" and codec in DATA_CODECS):
            continue
        else:
            off.append(f"stream:{kind}:{codec}")
    if len(films) > 1:
        off.append(f"video-streams:{len(films)}")
    for x in films:
        if (x.get("codec") or "none") not in VIDEO_CODECS and f"codec:{x.get('codec') or 'none'}" not in off:
            off.append(f"codec:{x.get('codec') or 'none'}")
    if any(x.get("height") in VBI_HEIGHTS for x in films):
        off.append("picture:vbi-lines")
    return off


def says(v):
    """Whether a field that says a thing is there says so: it is given and is not none, false, 0 or empty."""
    return v not in (None, False, 0, "", "0", "false", "False") and v != [] and v != {}


def captions_said(sources, packages=(), probes=()):
    """Where a field of the records says there are closed captions, or None where none does: of a source record,
    closedCaptions of its essence or of any stream, a stream marked captions (its dispositions), and a caption signature,
    a window or a scan that shows them of any stream, a second picture's too; of a probe, closed_captions of any stream,
    a stream marked captions (its disposition) and side data named closed captions; of a package of the title, its
    essence's closedCaptions and any video rendition's, or a window of it that shows them. Whatever says there are none
    beside it, one of these is enough (gate_holds)."""
    for s in map(gate_dict, sources):
        if says(gate_dict(s.get("essence")).get("closedCaptions")):
            return "its record's essence says closed captions"
        for x in map(gate_dict, gate_list(s.get("streams"))):
            if says(x.get("closedCaptions")) or says(gate_dict(x.get("dispositions")).get("captions")) \
                    or says(x.get("captionSignature")) or read_shows(caption_read_of(x)):
                return "a stream of its record says closed captions"
    for p in map(gate_dict, probes):
        for x in map(gate_dict, gate_list(p.get("streams"))):
            if says(x.get("closed_captions")) or says(gate_dict(x.get("disposition")).get("captions")) \
                    or any("closed captions" in str(gate_dict(d).get("side_data_type")).lower()
                           for d in gate_list(x.get("side_data_list"))):
                return "a stream of its probe says closed captions"
    for k in map(gate_dict, packages):
        if says(gate_dict(k.get("essence")).get("closedCaptions")) or any(
                says(v.get("closedCaptions")) or windows_show(v.get("captionWindows"))
                for v in map(gate_dict, gate_list(gate_dict(k.get("renditions")).get("video")))):
            return "a package of the title says closed captions"
    return None


def probe_of_another(record, probe):
    """Why the probe kept beside a source record is not of the file the record describes, or None: it gives a size
    (format.size) that is not the record's (file.sizeBytes), or a container (format.format_name) where the record
    gives another (container.format). The plan's span, the film and its field order are the probe's word, so a probe
    of another file lets nothing go."""
    fmt, record = gate_dict(gate_dict(probe).get("format")), gate_dict(record)
    if "size" in fmt and (gate_digits(fmt["size"]) is None or gate_digits(fmt["size"]) != file_recorded(record.get("file"))[0]):
        return "its probe is of a file of another size than its record's"
    box = gate_dict(record.get("container"))
    if "format" in box and "format_name" in fmt and box["format"] != fmt["format_name"]:
        return "its probe is of a file of another container than its record's"
    return None


def windows_of_another(record):
    """Why the caption windows of a source record's picture are not of the file the record describes, or None: they name
    a file (captionSizeBytes, captionQh1, either of them) that is not the record's (file_told). Windows that name none
    are not said to be another's: they tell nothing (windows_tell)."""
    record = gate_dict(record)
    picture = picture_of(record.get("streams")) or {}
    if ("captionSizeBytes" in picture or "captionQh1" in picture) \
            and file_told(caption_read_of(picture)) != file_recorded(record.get("file")):
        return "the caption windows of its record's picture were read of another file than its record's"
    return None


def frames_proven(pkg, plan):
    """Whether the package record pkg proves that the picture of an original has no fields, over the plan's span of the
    original (plan_of) and its file: its scan says so (scan_holds: found and done, a read-through of the whole title,
    ok, complete, every packet but the leading pictures), every value of it that speaks of fields is given and agrees
    (proof_values), and its read-through (verified)
    - was of the very original: the size and the qh1 of the file it read (sizeBytes, qh1: file_told) are both the
      record's. A scan that names no file, as every one before 2026-12-23, may be of another original, or of a package;
      Its sha256 is that of every byte it read, and the record's where that gives one (that it is the caption scan's
      too, bytes_differ holds);
    - was of its picture: the index and the codec of the stream it read (streamIndex, codec) are the probe's film's;
    - read as many packets at least as the container says the original holds pictures, and as many at the frame step as the
      plan's span is long, within the tolerance (caption_tolerance): too few leave a part unread, and too many are not
      this original's;
    and the package has the original's frame rate (frameRate), as whole frames nothing was done to have. One value that
    is missing, null where a value is meant, or of another type, and there is no proof; so is a package without a scan."""
    if plan is None or None in plan["file"] or plan["pictures"] is None or plan["index"] is None or scan_holds(pkg) is not None:
        return False
    scan = gate_dict(pkg.get("scan"))
    verified = gate_dict(scan.get("verified"))
    packets, step = gate_count(verified.get("packets")), frame_step_of({"avg_frame_rate": scan.get("frameRate")})
    return (all(proof_values(scan).values()) and file_told(verified) == plan["file"]
            and sha256_told(verified) is not None and all(x == verified["sha256"] for x in plan["sha256"])
            and gate_count(verified.get("streamIndex")) == plan["index"] and verified.get("codec") == plan["codec"]
            and isinstance(plan["codec"], str) and step is not None and abs(step - plan["step"]) <= RATE_SLACK * plan["step"]
            and packets is not None and packets >= plan["pictures"]
            and abs(packets * plan["step"] - (plan["end"] - plan["start"])) <= caption_tolerance(plan))


def held_since(sources, packages=(), probes=()):
    """What holds an original since 2026-12-23 alone ({key: why}), beside what gate_holds held it for before: a probe
    (probe_of_another), or caption windows (windows_of_another), of another file than its record, for both keys; a field anywhere that says there are closed captions
    (captions_said); and, for interlaced, a scan of any package of the title that found progressive and says otherwise
    itself (scan_against), and that no package of the title proves the picture of each source to have no fields
    (frames_proven), windows being samples."""
    out = {}
    probes = list(probes)
    why = next(filter(None, map(scan_against, packages)), None)
    if why:
        out["interlaced"] = why
    for i, s in enumerate(sources):
        probe = probes[i] if i < len(probes) else None
        why = probe_of_another(s, probe) or windows_of_another(s)
        if why:
            out.setdefault("closedCaptions", why)
            out.setdefault("interlaced", why)
        s = gate_dict(s)
        plan = plan_of(probe, gate_dict(s.get("container")).get("durationMs"), s.get("file"))
        if not any(frames_proven(k, plan) for k in packages):
            out.setdefault("interlaced", "no scan of a package of the title read every frame of this very file and found "
                                         "it progressive")
    why = captions_said(sources, packages, probes)
    if why:
        out.setdefault("closedCaptions", why)
    return out


def gate_holds(sources, packages=(), probes=(), reads=()):
    """What the deletion gate keeps the originals of a version for that their essences may not say, read from
    their records, {key: why}. sources are their source records, one for each, or None where it can't be read;
    probes the probes kept of them, one for each, in their order, None where there is none or it can't be read
    (the plan's span of a record's picture is its probe's: plan_of); packages and
    reads as in_fields'. Both keys, closedCaptions and interlaced: no source; a record that can't be read, or
    whose streams are no list; a probe that can't be read as one (probe_shape); a probe that gives no one film
    (film_of), or whose film is not its record's picture; a record or a probe off the closed lists
    (record_off_list, off_list); a read that is no object or has no list of windows. interlaced: in
    fields (in_fields). closedCaptions: a stream of a record or a probe that is closed captions of its own
    (caption_stream), as of records written before they said so; a record's picture that says it carries them
    (a caption signature found, a scan or windows that show them), whatever its essence says; a captionSignature
    that is no boolean, or a scan - the record's, or a read's - that can't be read (scan_of); a record's picture of
    another codec than its probe's film; a scan the record keeps that doesn't tell none (scan_tells_none), whatever a
    deletion's read says, but one of an older form that found none, which counts as no scan (scan_outdated); an essence that says it
    knows its captions where its record's streams and its probe's plan don't bear that out (captions_known), as one
    of a record written before record logic 12 by its windows alone - but where those do tell none by the plan
    (windows_tell_none), it is the only source and every read given tells none over its plan (read_tells_none):
    the scan its record lacks is the read's, then, and so is the file its record's windows don't name. And, last, what
    holds it since 2026-12-23 alone (held_since): a probe or windows of another file, any field that says closed
    captions, whatever the rest says, and a picture no read-through of the very file proved to have no fields."""
    out = {}

    def both(why):
        out.setdefault("closedCaptions", why)
        out.setdefault("interlaced", why)

    if not sources:
        both("no source of it is known")
    for s in sources:
        if not isinstance(s, dict):
            both("a source record of it can't be read")
    good = [s for s in sources if isinstance(s, dict)]
    why = in_fields(good, packages, [p for p in probes if isinstance(p, dict)], reads)
    if why:
        out.setdefault("interlaced", why)
    probes = list(probes)
    probe_of = {id(s): probes[i] if i < len(probes) else None for i, s in enumerate(sources)}
    for s in good:
        streams = s.get("streams")
        if not isinstance(streams, list):
            both("its record's streams can't be read")
            streams = []
        if any(isinstance(x, dict) and x.get("type") in ("subtitle", "data")
               and (x.get("closedCaptions") or str(x.get("codec") or "").lower() in CAPTION_CODECS)
               for x in streams):
            out.setdefault("closedCaptions", "a stream of its record is closed captions of its own")
        picture = picture_of(streams) or {}
        if "captionSignature" in picture and not isinstance(picture["captionSignature"], bool):
            out.setdefault("closedCaptions", "its record's captionSignature of its picture is no boolean")
        if "captionScan" in picture and scan_of(picture["captionScan"]) is None:
            out.setdefault("closedCaptions", "its record's scan of its picture's packets can't be read")
        if picture.get("captionSignature") is True or read_shows(caption_read_of(picture)):
            out.setdefault("closedCaptions", "its record's picture carries closed captions")
        off = record_off_list(s)
        if off:
            both("off the closed lists: " + ", ".join(off))
        probe = probe_of.get(id(s))
        if probe_shape(probe) is None:
            film = film_of(probe)
            if film is None:
                both("its probe gives no one film: none, or two streams that could each be it")
            elif not picture or picture.get("index") != film.get("index"):
                both("its record's picture is not its probe's film")
            elif picture.get("codec") != film.get("codec_name"):
                out.setdefault("closedCaptions", f"its record's picture is {picture.get('codec')}, where its probe's "
                                                 f"film is {film.get('codec_name')}")
        essence = gate_dict(s.get("essence"))
        plan = plan_of(probe, gate_dict(s.get("container")).get("durationMs"), s.get("file"))
        scanned = len(sources) == 1 and bool(reads) and all(read_tells_none(r, plan) for r in reads) \
            and windows_tell_none(caption_read_of(picture), plan)
        if essence.get("closedCaptionsKnown") is True and not captions_known(streams, off, plan) and not scanned:
            out.setdefault("closedCaptions", "its essence says it knows its closed captions, which its record's "
                                             "streams don't bear out")
        if "captionScan" in picture and not scan_outdated(picture["captionScan"]) \
                and not scan_tells_none(picture["captionScan"], plan):
            out.setdefault("closedCaptions", "its record's scan of its picture's packets does not tell that there are "
                                             "no closed captions, whatever another read says")
    for p in probes:
        why = probe_shape(p)
        if why:
            both(why)
            continue
        if any(caption_stream(x) for x in p["streams"]):
            out.setdefault("closedCaptions", "a stream of its probe is closed captions of its own")
        off = off_list(p)
        if off:
            both("off the closed lists: " + ", ".join(off))
    for r in reads:
        if not isinstance(r, dict) or not isinstance(r.get("windows"), list):
            both("the read its deletion carries can't be read")
        elif "scan" in r and scan_of(r["scan"]) is None:
            out.setdefault("closedCaptions", "the scan of the read its deletion carries can't be read")
    for key, why in held_since(sources, packages, probes).items():
        out.setdefault(key, why)
    return out


def essence_as_read(essence, reads, plan):
    """The essence of a source as the reads its deletion events carry (captionsRead: {windows, span, gop, scan, at};
    one, or a list of them) tell it over the plan's span of its stored probe (plan_of), the worst deciding:
    where one of them shows captions, it carries them, known; where every one tells none (read_tells_none, by
    the plan: its windows and a scan of every packet), it knows its captions, carried where its record says so; where
    one is unclear (read_unclear), its captions are not known, whatever its record and the other reads say; where one
    counted interlaced frames, or a count of it can't be read, its picture is in fields. A read of windows alone that
    tell none says nothing more: the essence as its record says it. Whether the file is on the closed lists is its record's and its probe's to say
    (gate_holds), not a read's."""
    essence = gate_dict(essence)
    reads = [] if reads is None else list(reads) if isinstance(reads, (list, tuple)) else [reads]
    if not reads:
        return essence
    out = dict(essence)
    windows = [gate_dict(r).get("windows") for r in reads]
    if any(read_shows(r) for r in reads):
        out.update(closedCaptions=True, closedCaptionsKnown=True)
    elif all(read_tells_none(r, plan) for r in reads):
        out.update(closedCaptions=essence.get("closedCaptions") is not False, closedCaptionsKnown=True)
    elif any(read_unclear(r, plan) for r in reads):
        out.pop("closedCaptionsKnown", None)
    if any(windows_count_fields(w) for w in windows):
        out["interlaced"] = True
    return out


# ---- what the originals and the package carry, computed from their records: a stated essence is trusted nowhere
ISO639 = {
    "eng": "en", "ger": "de", "deu": "de", "fre": "fr", "fra": "fr", "ita": "it", "spa": "es", "jpn": "ja",
    "chi": "zh", "zho": "zh", "dut": "nl", "nld": "nl", "por": "pt", "rus": "ru", "pol": "pl", "cze": "cs",
    "ces": "cs", "ukr": "uk", "hin": "hi", "kor": "ko", "swe": "sv", "nor": "no", "nob": "nb", "dan": "da",
    "fin": "fi", "tur": "tr", "ara": "ar", "heb": "he", "hun": "hu", "gre": "el", "ell": "el", "rum": "ro",
    "ron": "ro", "tha": "th", "vie": "vi", "ind": "id", "may": "ms", "msa": "ms", "cat": "ca", "hrv": "hr",
    "slv": "sl", "slo": "sk", "slk": "sk", "srp": "sr", "bul": "bg", "est": "et", "lav": "lv", "lit": "lt",
    "ice": "is", "isl": "is", "fil": "fil", "tel": "te", "tam": "ta", "und": "und", "zxx": "zxx", "mul": "mul",
    "baq": "eu", "eus": "eu", "glg": "gl", "kan": "kn", "mal": "ml", "ben": "bn", "mar": "mr", "urd": "ur",
    "per": "fa", "fas": "fa", "wel": "cy", "cym": "cy", "arm": "hy", "hye": "hy", "geo": "ka", "kat": "ka",
    "mac": "mk", "mkd": "mk", "alb": "sq", "sqi": "sq", "tgl": "tl", "lao": "lo", "khm": "km", "bur": "my",
    "mya": "my", "sin": "si", "nep": "ne", "pan": "pa", "guj": "gu", "tib": "bo", "bod": "bo", "mon": "mn",
    "kaz": "kk", "uzb": "uz", "aze": "az", "bel": "be", "bos": "bs", "gle": "ga", "bre": "br", "ltz": "lb",
    "afr": "af", "swa": "sw", "zul": "zu", "xho": "xh", "amh": "am", "som": "so", "hau": "ha", "yor": "yo",
    "ibo": "ig", "epo": "eo", "lat": "la", "yid": "yi", "jav": "jv", "sun": "su", "mao": "mi", "mri": "mi",
    "grn": "gn", "que": "qu", "nno": "nn", "fao": "fo", "kal": "kl", "iku": "iu", "tat": "tt", "kur": "ku",
    "pus": "ps", "tuk": "tk", "kir": "ky", "tgk": "tg", "mlt": "mt", "roh": "rm", "sco": "sco", "haw": "haw",
}


def lang(raw):
    """(BCP 47 code, the code the file carried) — 'eng' becomes 'en' and keeps 'eng' beside it."""
    if not raw:
        return None, None
    r = str(raw).strip().lower()
    if re.fullmatch(r"[a-z]{2}(-[a-z0-9]{2,8})?", r):
        return r, None
    if r in ISO639:
        return ISO639[r], r
    if re.fullmatch(r"[a-z]{3}", r):
        return r, None
    return "und", r


# The subtitles that are pictures and those that are styled, and the sound that is lossless, by ffprobe's codec_name;
# the formats of a package's subtitle that is one of pictures; and the format of a subtitle's styled original: an ASS
# or SSA script, as libass reads either (its [Script Info] says which), its text and styles as the stream or the file
# had them.
IMAGE_SUBS = ("hdmv_pgs_subtitle", "dvd_subtitle", "dvb_subtitle", "xsub")
STYLED_SUBS = ("ass", "ssa")
LOSSLESS_AUDIO = ("truehd", "mlp", "flac", "alac", "s302m", "wmalossless", "mp4als", "tak", "wavpack", "ape", "tta")
# The sound that is known to be lossy, all of adpcm_* beside it, and DTS of these profiles; every other pcm_* is lossless. Of a sound
# that is on neither list nobody here knows it (sound_told).
LOSSY_AUDIO = ("aac", "aac_latm", "ac3", "eac3", "ac4", "mp1", "mp2", "mp3", "opus", "vorbis", "speex", "wmav1", "wmav2", "wmapro",
               "wmavoice", "pcm_alaw", "pcm_mulaw", "amr_nb", "amr_wb", "cook", "ra_144", "ra_288", "qdm2", "nellymoser", "atrac3", "atrac3p")
LOSSY_DTS = ("DTS", "DTS-ES", "DTS 96/24", "DTS-HD HRA", "DTS Express")
IMAGE_FORMATS = ("pgs", "sup", "vobsub", "dvb")
STYLED_FORMATS = ("ass",)
# What says an attachment is a font (font_named): a MIME type in any of the words a font's carries —
# font/ttf, font/otf, font/collection, application/x-truetype-font, application/vnd.ms-opentype,
# application/font-sfnt, application/x-font-ttf — or a font's file name.
FONT_MIME_RE = re.compile(r"font|opentype|truetype|sfnt", re.I)
FONT_FILE_RE = re.compile(r"\.(ttf|otf|ttc|woff2?)$", re.I)


def font_named(mime, filename):
    """Whether an attachment is a font by its MIME type or its file name."""
    return bool(mime and FONT_MIME_RE.search(str(mime)) or filename and FONT_FILE_RE.search(str(filename).strip()))


def sound_kind(codec, profile):
    """(lossless, objectAudio) of a sound stream by ffprobe's codec_name and profile."""
    codec, profile = str(codec or "").lower(), str(profile or "")
    return (codec in LOSSLESS_AUDIO or codec.startswith("pcm_") and codec not in LOSSY_AUDIO or codec == "dts" and "MA" in profile,
            "atmos" if "atmos" in profile.lower() else "dts-x" if "dts:x" in profile.lower() else "none")


def sound_told(codec, profile):
    """Whether it is known of a sound stream that it is lossless, or that it is not."""
    codec = str(codec or "").lower()
    return sound_kind(codec, profile)[0] or codec in LOSSY_AUDIO or codec.startswith("adpcm_") or codec == "dts" and profile in LOSSY_DTS


def subtitle_form(codec):
    """image for a subtitle stream of pictures, by ffprobe's codec_name, else text."""
    return "image" if str(codec or "").lower() in IMAGE_SUBS else "text"


def bit_depth(st):
    """The bits a sample of a probe's video stream has: bits_per_raw_sample, else as its pix_fmt says: the number before le
    or be at its end, one of more than 8 (yuv420p10le, gray10le, p010le, rgb48le: 16), or 8 where it gives no order of
    bytes; None untold, or of another one that gives an order (rgb565le)."""
    bits = gate_digits(st.get("bits_per_raw_sample"))
    if bits:
        return bits
    pixels = st.get("pix_fmt") if isinstance(st.get("pix_fmt"), str) else ""
    m = re.search(r"(9|1[0246]|48|64)(?:le|be)$", pixels)
    if m:
        return min(16, int(m.group(1)))
    return 8 if pixels and not pixels.endswith(("le", "be")) else None


def side_data(st):
    """The side data of a probe's stream, [(its type, the entry)]."""
    return [(str(x.get("side_data_type") or ""), x) for x in map(gate_dict, gate_list(st.get("side_data_list")))]


# The codec tags that say Dolby Vision, of HEVC, H.264, AV1 and VVC, and a transport stream's (DOVI): a container that has one needs no
# configuration record beside it for its picture to have it, and a probe then lists none. In any case, as every word of a tag.
DOLBY_VISION_TAGS = ("dvh1", "dvhe", "dva1", "dvav", "dav1", "dvc1", "dvi1", "dovi")


def dolby_vision(st):
    """Whether a probe's video stream has Dolby Vision: its side data (DOVI, Dolby Vision) or its codec's tag says so."""
    return any("dovi" in kind.lower() or "dolby vision" in kind.lower() for kind, _ in side_data(st)) \
        or str(st.get("codec_tag_string")).strip().lower() in DOLBY_VISION_TAGS


def tags_of(st, name):
    """What a probe's stream says under the tag name, in any case, each value as a text in small letters; none is left out."""
    return [str(v).strip().lower() for k, v in gate_dict(st.get("tags")).items() if str(k).lower() == name and v not in (None, "")]


def stereo3d(st):
    """How a probe's video stream holds two views, None for one: its Stereo 3D side data says it, unknown where that gives no type,
    or its stereo_mode tag, or its codec lists more than one view (view_ids_available: multiview)."""
    said = [str(x.get("type") or "unknown").lower() for kind, x in side_data(st) if "stereo 3d" in kind.lower()] + tags_of(st, "stereo_mode")
    if len(re.findall(r"[0-9]+", str(st.get("view_ids_available")))) > 1:
        said.append("multiview")
    return next((x for x in said if x not in ("mono", "2d")), None)


# What a probe may list beside a picture (side_data_type) that says nothing a package loses, or that is compared by its own name:
# the metadata of HDR10 (hdr10Metadata), HDR10+ (hdr10Plus), Dolby Vision (dolbyVision), two views (stereo3d); a buffer's size;
# and how the picture is turned, which the README leaves out. Any other is named (pictureMetadata).
PICTURE_SIDE_DATA = ("Mastering display metadata", "Content light level metadata", "DOVI configuration record", "Stereo 3D",
                     "HDR10+ Dynamic Metadata (SMPTE 2094-40)", "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)", "CPB properties", "Display Matrix")
# The same of its first frame, by the words a frame has for them (a scan's firstFrame): what is compared by its own name, how it is turned or
# cut for a screen, its time, the grain a decoder adds and a note of its encoder.
FRAME_SIDE_DATA = ("Mastering display metadata", "Content light level metadata", "Dolby Vision RPU Data", "Dolby Vision Metadata", "Stereo 3D",
                   "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)", "3x3 displaymatrix", "AVPanScan", "GOP timecode", "SMPTE 12-1 timecode",
                   "Film grain parameters", "H.26[45] User Data Unregistered SEI message")
# The pix_fmt of a picture that has no transparency. One that is not of these has it (yuva420p, rgba), or isn't known.
OPAQUE = re.compile(r"(yuvj?4(00|10|11|20|22|40|44)p|yuyv422|uyvy422|gray|gbrp|nv(12|16|20|21|24)|p[024]1[026]|x2(rgb|bgr)10|(rgb|bgr)(24|48))(9|1[0246])?(le|be)?")
# The pix_fmt of a picture whose colour detail 4:2:0 holds whole: 4:2:0 itself, and grey, which has no colour. Any other has more
# (4:2:2, 4:4:4, 4:1:1, 4:4:0, RGB, a palette) or isn't known to have no more; 4:1:0, which no codec on the closed lists has, is
# named with them.
CHROMA_HELD = re.compile(r"(yuv[aj]?420p|nv(12|21)|p01[026]|gray|ya)(8|9|1[0246])?(le|be)?")


def picture_unseen(film):
    """What the probe of an original says of its picture (film) that no package keeps and no other key names, {key: why}:
    pictureMetadata, side data that is not on the list (PICTURE_SIDE_DATA), as a crop, a sphere or another maker's metadata of its
    light; alpha, a transparent picture, by its pix_fmt (OPAQUE) or a tag alpha_mode; and chroma, more colour detail than 4:2:0
    holds, or a pix_fmt that doesn't say (CHROMA_HELD): no record of a package says the sampling of its rendition, and every
    encode is 4:2:0."""
    out, side = {}, film.get("side_data_list", [])
    other = ["what can't be read"] if not isinstance(side, list) else [kind or "without a name" for kind, _ in side_data(film) if kind not in PICTURE_SIDE_DATA]
    if other:
        out["pictureMetadata"] = f"its probe lists beside its picture what no package keeps: {', '.join(other)}"
    if not OPAQUE.fullmatch(str(film.get("pix_fmt"))) or any(x != "0" for x in tags_of(film, "alpha_mode")):
        out["alpha"] = f"its picture is transparent, or may be ({film.get('pix_fmt')}), and no package's is"
    if not CHROMA_HELD.fullmatch(str(film.get("pix_fmt"))):
        out["chroma"] = f"its picture has more colour detail than 4:2:0, or may have ({film.get('pix_fmt')}), and every encode is 4:2:0"
    return out


def gate_same(a, b):
    """Whether two values of records are one: of the same JSON type and equal, all the way down (1 is not true, nor 1.0)."""
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def probe_facts(st):
    """What a probe says of a stream that its record has to repeat: its kind, codec and language; of a video stream
    whether it is a cover, its size, its bit depth, its HDR10 metadata, Dolby Vision and two views; of sound its
    channels, one where the probe gives none, as a record writes it, and what it is by its codec and profile; of a
    subtitle its form; of an attachment whether it is a font."""
    kind, codec = st.get("codec_type"), st.get("codec_name")
    out = {"kind": kind, "codec": codec, "language": lang(gate_dict(st.get("tags")).get("language"))}
    if kind == "video":
        said = side_data(st)
        out.update(cover=attached_picture(st), width=st.get("width"), height=st.get("height"), bitDepth=bit_depth(st),
                   dolbyVision=dolby_vision(st), stereo3d=stereo3d(st),
                   hdr10Metadata=any(("Mastering display" in k or "Content light" in k) and set(x) > {"side_data_type"}
                                     for k, x in said))
    elif kind == "audio":
        out.update(channels=gate_digits(st.get("channels")) or 1, sound=sound_kind(codec, st.get("profile")))
    elif kind == "subtitle":
        out.update(form=subtitle_form(codec), styled=str(codec or "").lower() in STYLED_SUBS)
    elif kind == "attachment":
        out.update(font=font_named(gate_dict(st.get("tags")).get("mimetype"), gate_dict(st.get("tags")).get("filename")))
    return out


def record_facts(x):
    """The same of a stream of a source record. An attachment that is a font by its first bytes alone is no font by what
    its probe says, and its record says by which bytes (signature)."""
    kind = x.get("type")
    out = {"kind": kind, "codec": x.get("codec"), "language": (x.get("language"), x.get("languageRaw"))}
    if kind == "video":
        hdr = gate_dict(x.get("hdr"))
        out.update(cover=gate_dict(x.get("dispositions")).get("attachedPic", False), width=x.get("width"),
                   height=x.get("height"), bitDepth=x.get("bitDepth"), dolbyVision=hdr.get("format") == "dolby-vision",
                   stereo3d=x.get("stereo3d"),
                   hdr10Metadata=bool(hdr.get("masteringDisplay") or hdr.get("contentLightLevel")))
    elif kind == "audio":
        out.update(channels=x.get("channels"), sound=(x.get("lossless"), x.get("objectAudio")))
    elif kind == "subtitle":
        out.update(form=x.get("form"), styled=x.get("styled"))
    elif kind == "attachment":
        out.update(font=x.get("role") == "font" and not x.get("signature"))
    return out


def record_against_probe(record, probe):
    """Why a source record is not the one of the probe kept beside it, or None: the two list the same streams, by their
    index, and the record says of each what the probe does (probe_facts, record_facts). A stream the record leaves out
    would be lost without a word."""
    streams, of = gate_dict(record).get("streams"), gate_dict(probe).get("streams")
    if not isinstance(streams, list) or not isinstance(of, list) or not all(isinstance(x, dict) for x in streams + of):
        return "the streams of its record, or of its probe, can't be read"
    mine, theirs = ([gate_count(x.get("index")) for x in side] for side in (streams, of))
    if None in mine + theirs or len(set(mine)) < len(mine) or len(set(theirs)) < len(theirs):
        return "a stream of its record, or of its probe, has no index of its own"
    if set(mine) != set(theirs):
        return "its record and its probe do not list the same streams: " \
            + ", ".join(str(i) for i in sorted(set(mine) ^ set(theirs)))
    told = {gate_count(x.get("index")): record_facts(x) for x in streams}
    for st in of:
        i = gate_count(st.get("index"))
        facts = probe_facts(st)
        if told[i]["kind"] != facts["kind"]:
            return f"stream {i} is {facts['kind']} by its probe, {told[i]['kind']} by its record"
        other = [k for k in facts if not gate_same(facts[k], told[i][k])]
        if other:
            return f"its record says otherwise than its probe of stream {i}: {', '.join(other)}"
    return None


# The lowest release of ffprobe a probe is taken from: an older one has no word for object sound (6.1) or a second view (7.1), and lists
# neither as if there were none.
FFPROBE_LEAST = (7, 1)


def probe_unsure(record, probe):
    """Why the probe kept beside a source record may not say all that its file holds, or None: it holds an error; it lists other than as
    many streams as its format counts (nb_streams), or that count can't be read; or the record doesn't say that an ffprobe of FFPROBE_LEAST
    or later wrote it (probe.version, the first line of ffprobe -version), a build without a release's number too."""
    many, listed = gate_digits(gate_dict(probe.get("format")).get("nb_streams")), len(probe["streams"])
    if "error" in probe:
        return "its probe holds an error: it was not read to its end"
    if many != listed:
        return f"its probe lists {listed} streams, and counts {'none' if many is None else many}"
    version = gate_dict(record.get("probe")).get("version")
    release = re.match(r"ffprobe version n?([0-9]{1,3})\.([0-9]{1,3})(?![0-9])", version) if isinstance(version, str) else None
    if not release or tuple(map(int, release.groups())) < FFPROBE_LEAST:
        return f"its probe is not known to be of an ffprobe of {'.'.join(map(str, FFPROBE_LEAST))} or later ({version!r})"
    return None


def track_essence(audio, subs, closed_captions):
    """What a file's or a package's tracks are for, the same for both."""
    def langs(items, purposes):
        return sorted({lang(x.get("language"))[0] for x in items if x.get("purpose") in purposes and x.get("language")})
    return {"commentarySubtitles": sum(1 for x in subs if x.get("purpose") == "commentary"),
            "audioDescriptionTracks": sum(1 for x in audio if x.get("purpose") == "description"),
            "sdhSubtitleLanguages": langs(subs, ("sdh",)),
            "forcedSubtitleLanguages": langs(subs, ("forced", "signs-songs")),
            "closedCaptions": bool(closed_captions)}


def most_channels(tracks):
    """The most channels a track has, 0 of no track; None where a track doesn't say how many it has."""
    counts = [gate_count(x.get("channels")) for x in tracks]
    return None if None in counts else max(counts, default=0)


def source_essence(streams, chapters, off=None, plan=None):
    """What a file carries, reduced to what a package can fail to carry. Its closed captions are its
    first picture's, or a stream's that is closed captions of its own (closedCaptions of a subtitle or
    data stream), and known (closedCaptionsKnown) where such a stream or the picture's caption signature
    (captionSignature) says them, or where the picture's caption read tells them — a window or the scan of its
    packets shows them, or every window was read and none does, AND a scan of every packet of it (captionScan)
    found no caption signature, of a file on the closed lists of how captions are carried (off,
    its off_list, empty): of a stream read in windows alone, however many of them, of one a window of which could
    not be read (no frames, captions false) and none
    shows them, or of a file off the lists, closedCaptions false says nothing was seen, not that there is
    nothing, and the deletion gate keeps the original for it.
    Its picture is in fields (interlaced) where its field order marks it so (tt, bb, tb, bt) or a caption
    window of it counted interlaced frames (windows_count_fields). The picture's read tells none as
    read_tells_none holds it over the plan's span of its probe (plan, plan_of): six at their places, on
    frames of their own, each of half its packets and 24 frames, or the whole picture, and the scan (captions_known)."""
    streams = [x for x in gate_list(streams) if isinstance(x, dict)]
    a, sub = ([x for x in streams if x.get("type") == kind] for kind in ("audio", "subtitle"))
    v0 = picture_of(streams) or {}
    hdr = gate_dict(v0.get("hdr"))
    most = most_channels(a)
    words = lambda items: sorted({x["language"] for x in items if x.get("language") and isinstance(x["language"], str)})
    return {
        "maxAudioChannels": most, "surround": None if most is None else most > 2,
        "losslessAudio": any(x.get("lossless") for x in a),
        "objectAudio": any(x.get("objectAudio") in ("atmos", "dts-x") for x in a),
        "maxVideoHeight": v0.get("height"), "videoBitDepth": v0.get("bitDepth"),
        "hdr10Metadata": bool(hdr.get("masteringDisplay") or hdr.get("contentLightLevel")),
        "dolbyVision": hdr.get("format") == "dolby-vision", "stereo3d": bool(v0.get("stereo3d")),
        "interlaced": (v0.get("fieldOrder") or "progressive") not in ("progressive", "unknown", None)
        or "captionWindows" in v0 and windows_count_fields(v0.get("captionWindows")),
        "audioLanguages": words(a), "subtitleLanguages": words(sub),
        "subtitleTracks": len(sub), "imageSubtitles": any(x.get("form") == "image" for x in sub),
        "styledSubtitles": any(x.get("styled") for x in sub),
        "fonts": any(x.get("type") == "attachment" and x.get("role") == "font" for x in streams),
        "chapters": bool(chapters),
        "commentaryTracks": sum(1 for x in a if x.get("purpose") == "commentary"),
        **track_essence(a, sub, v0.get("closedCaptions", False)
                        or any(x.get("closedCaptions") for x in streams if x.get("type") in ("subtitle", "data"))),
        **({"closedCaptionsKnown": True} if captions_known(streams, off, plan) else {}),
    }


def says_hdr10(videos):
    """Whether the top one of a package's video renditions is in PQ, and every one of them in PQ says that it carries the original's HDR10
    metadata (hdr10Metadata), as the packager read it from the stream's side data and its first frames."""
    pq = [x for x in videos if x.get("videoRange") == "PQ"]
    return bool(pq) and pq[0] is videos[0] and all(x.get("hdr10Metadata") is True for x in pq)


def package_essence(man, source=None, streams=None):
    """What a package carries, in the terms of a source's essence. The 5.1 companions under
    renditions.audioSurround count for the channels and the languages it carries; a track is counted
    once, by its stereo rendition, for what a track is for. A top video rendition that is the
    original's own stream, copied (encoder 'copy'), in PQ, carries the HDR10 metadata in its bitstream
    when the original — source, its essence — had it, and so does a package every video rendition of
    which in PQ, the top one among them, says its init segment carries the original's (hdr10Metadata),
    encoded or not. One in PQ that says nothing of it — one whose init segment could not take it — and
    anything else re-encoded is taken to have lost it.

    A package has closed captions when its top video rendition says its own stream carries them
    (closedCaptions): CEA-608/708 captions in the stream's SEI, as the packager read them from the
    rendition's frames — a copy of the original's stream keeps the original's, an encode those
    its encoder wrote. The top rendition is the package's full picture, as a source's essence has the
    captions of its first video stream: what a lower rung lacks, the top one still carries. A top
    rendition that says nothing of them has none, and neither has the package.

    A package that says what its picture is as far as fields go (scan) has what was done of it (scan: its done),
    and none says nothing of it.

    A package has styled subtitles when a subtitle keeps its styled original (styled), and fonts when
    it lists a font file (fonts). Where the source's streams are given — a source record's streams —
    it has them only when it carries them for every stream that has them: each styled subtitle stream
    by a subtitle made from it that keeps its original, each font attachment by a font file taken from
    it, both by sourceStreamIndex. A styled track kept as WebVTT alone, or a font left out, so leaves
    the package without them, and the deletion gate names them. Of a package of several originals, where none are
    given, one is enough: which of them it lacks, the gate says of each by itself (tracks_lost)."""
    man = gate_dict(man)
    ren = gate_dict(man.get("renditions"))
    vids, auds, more, subs, files = ([x for x in gate_list(v) if isinstance(x, dict)] for v in (
        ren.get("video"), ren.get("audio"), ren.get("audioSurround"), man.get("subtitles"), man.get("fonts")))
    every = auds + more
    v0 = vids[0] if vids else {}
    codec = v0.get("codec") if isinstance(v0.get("codec"), str) else ""
    copied_pq = v0.get("encoder") == "copy" and v0.get("videoRange") == "PQ"
    named = lambda x: isinstance(x.get("path"), str) and bool(x["path"].strip())
    styled = {gate_count(x.get("sourceStreamIndex")) for x in subs if named(gate_dict(x.get("styled")))
              and x["styled"].get("format") in STYLED_FORMATS}
    fonts = {gate_count(x.get("sourceStreamIndex")) for x in files if named(x)}
    most = most_channels([dict(x, channels=x.get("channels") or 0) for x in every])
    words = lambda items: sorted({lang(x["language"])[0] for x in items if x.get("language")})
    done = gate_dict(man.get("scan")).get("done")

    def carried(taken, has):
        # every stream of the source that has it is one the package took it from
        return bool(taken) and (streams is None or all(gate_count(x.get("index")) in taken - {None} for x in gate_list(streams)
                                                       if isinstance(x, dict) and has(x)))

    return {
        "maxAudioChannels": most, "surround": None if most is None else most > 2,
        "losslessAudio": False, "objectAudio": False, "maxVideoHeight": v0.get("height"),
        "videoBitDepth": 10 if codec.startswith(("hev1.2", "hvc1.2")) else (8 if codec else None),
        "hdr10Metadata": bool((copied_pq or says_hdr10(vids)) and gate_dict(source).get("hdr10Metadata")),
        "dolbyVision": False,
        "stereo3d": False, "interlaced": False,
        "audioLanguages": words(every), "subtitleLanguages": words(subs),
        "subtitleTracks": len(subs),
        "imageSubtitles": any(x.get("format") in IMAGE_FORMATS for x in subs),
        "styledSubtitles": carried(styled, lambda x: x.get("type") == "subtitle" and x.get("styled")),
        "fonts": carried(fonts, lambda x: x.get("type") == "attachment" and x.get("role") == "font"),
        "chapters": False,
        "commentaryTracks": sum(1 for x in auds if x.get("purpose") == "commentary"),
        **track_essence(auds, subs, v0.get("closedCaptions") is True),
        **({"scan": done.strip()} if isinstance(done, str) and done.strip() else {}),
    }


# The keys of the gate no person's answer lets an original go by: its closed captions and its fields (ADR-0015), and what
# is not known because the records can't be held to each other (records), or the package is not there to stand for it
# (package), not known to be as long (duration), not known to be made of every original of its version, or its picture of
# their film (sources), or its
# picture is not an encode of a known encoder (copiedPicture): what proves a package's picture whole is that its frames
# were decoded and encoded, and nothing proves it of a copy; or a sound that is not known to start where it did (soundStart),
# or a picture not known to have all its pictures (pictures): a film out of step, or with a hole in it, is no whole one. Every
# other key is a loss a person may accept by its name.
CARRIED_KEYS = ("closedCaptions", "interlaced")
NEVER_ACCEPTED = (*CARRIED_KEYS, "package", "records", "duration", "copiedPicture", "sources", "soundStart", "pictures")
# The encoders a rendition's encoder may name.
ENCODERS = ("hevc_nvenc", "h264_nvenc", "libx265", "libx264")


def essence_against(stated, computed, skip=()):
    """Which keys of an essence as a record states it are not what its own record makes of it (computed): left out,
    another value, or one the record gives no reason for. skip, those another rule holds. All of them where the essence
    is no object."""
    stated = gate_dict(stated)
    return sorted(k for k in set(stated) | set(computed) if k not in skip
                  and not (k in stated and k in computed and gate_same(stated[k], computed[k])))


def source_against(record, probe):
    """Why what a source record says its original carries can't be relied on, or None: it is not the record of the probe
    kept beside it (record_against_probe), that probe may not say all (probe_unsure), or its stated essence is not what its own streams and the probe's chapters
    make (source_essence). What it knows of its closed captions is gate_holds' to hold."""
    if not isinstance(record, dict):
        return "a source record of it can't be read"
    why = record_against_probe(record, probe) or probe_unsure(record, probe)
    if why:
        return why
    other = essence_against(record.get("essence"), source_essence(record.get("streams"), gate_dict(probe).get("chapters")),
                            ("closedCaptionsKnown",))
    return "the essence its record states is not what its streams and its probe say: " + ", ".join(other) if other else None


def package_against(package, essence, streams):
    """Why what a package record says it carries can't be relied on, or None: its stated essence is not what its own
    renditions, subtitles and fonts make (package_essence) for the original of essence, whose record's streams are
    streams."""
    other = essence_against(gate_dict(package).get("essence"), package_essence(package, essence, streams))
    return "the essence its package states is not what its renditions, subtitles and fonts say: " + ", ".join(other) \
        if other else None


def package_standing(package, marker, record_sha, sums_sha):
    """Why the package of a version does not stand for an original, or None where it does: its record (package) is
    there and can be read; it is finished, the text of its .complete marker (marker, None: there is none) being the
    sha256:<hex> of package.json (record_sha); it is not stale (state is complete); and its checksums are filled and
    are the file beside it (sums_sha, the sha256:<hex> of checksums.sha256, None: there is none), none pending."""
    if not isinstance(package, dict):
        return "it has no package, or one that can't be read"
    if not isinstance(marker, str) or not isinstance(record_sha, str) or marker.strip() != record_sha:
        return "its package is not finished: no .complete beside it that names its record"
    if package.get("state") != "complete":
        return f"its package is {package.get('state')!r}, not complete"
    sums = gate_dict(package.get("checksums"))
    if "pending" in sums or not isinstance(sums.get("sha256"), str):
        return "the checksums of its package are pending"
    if sums["sha256"] != sums_sha:
        return "the checksums file of its package is not there, or not the one its record names"
    return None


# The range a picture's light is coded in, by ffprobe's color_transfer: the VIDEO-RANGE of a rendition of the same. Any
# other word is of no range known here; none at all, or unknown, is SDR but of a Dolby Vision picture, one with HDR10 metadata, or one
# whose primaries or matrix are of another than SDR: each of them none, unknown or one of these.
PQ_TRANSFERS = ("smpte2084",)
HLG_TRANSFERS = ("arib-std-b67",)
SDR_TRANSFERS = ("bt709", "smpte170m", "smpte240m", "bt470m", "bt470bg", "bt1361e", "iec61966-2-1", "iec61966-2-4",
                 "bt2020-10", "bt2020-12")
SDR_PRIMARIES = ("bt709", "bt470m", "bt470bg", "smpte170m", "smpte240m", "film")
SDR_MATRICES = ("bt709", "fcc", "bt470bg", "smpte170m", "smpte240m", "gbr")
# How far a width may lie under the original's and be the same: an encoder rounds a side to an even number.
WIDTH_SLACK = 2
# What says no ratio of a picture's samples: they are taken as square then.
NO_RATIO = (None, "0:1", "N/A")


def lit(st):
    """Whether a stream or a frame lists HDR10 metadata among its side data, whatever that says."""
    return any("Mastering display" in kind or "Content light" in kind for kind, _ in side_data(st))


def frames_told(scans):
    """What the first frame of a picture says by each scan of its packets (firstFrame), in the words of a probe's stream, None of a scan that
    doesn't say it."""
    return [{"color_primaries": x["primaries"], "color_transfer": x["transfer"], "color_space": x["matrix"], "side_data_list": [
        {"side_data_type": kind} for kind in x["sideData"]]} if x else None for x in (scan.get("firstFrame") for scan in scans)]


def video_range(film, frames=()):
    """PQ, HLG or SDR, the range of a probe's picture stream, None where that isn't told. The probe gives what the container says, where it says
    anything, and the stream may say another: frames are its first frame's own words (frames_told), and the wider range counts. PQ and
    HLG both, or a word that is none of a range known here, tell none, and neither does one of them that names no transfer and has a sign of
    another range than SDR, unless another names PQ or HLG."""
    names, untold = set(), False
    for x in (film, *frames):
        transfer = x.get("color_transfer")
        name = next((name for name, words in (("PQ", PQ_TRANSFERS), ("HLG", HLG_TRANSFERS), ("SDR", SDR_TRANSFERS)) if transfer in words), None)
        if name:
            names.add(name)
        elif transfer not in (None, "unknown"):
            return None
        else:
            untold = untold or x.get("color_primaries") not in (None, "unknown", *SDR_PRIMARIES) \
                or x.get("color_space") not in (None, "unknown", *SDR_MATRICES) or dolby_vision(x) or lit(x)
    wide = names & {"PQ", "HLG"}
    return None if len(wide) > 1 or untold and not wide else wide.pop() if wide else "SDR"


def shown_width(width, ratio):
    """The width a picture is shown at, its samples as wide as ratio says ('64:45'; none or 0:1: as wide as high), or None
    where either can't be read."""
    width = gate_count(width)
    if width is None or ratio in NO_RATIO:
        return width
    m = re.fullmatch(r"([0-9]{1,9}):([0-9]{1,9})", ratio) if isinstance(ratio, str) else None
    return width * int(m.group(1)) / int(m.group(2)) if m and int(m.group(1)) and int(m.group(2)) else None


def square(ratio):
    """Whether a ratio of samples shown_width can read says they are as wide as high, or none says otherwise."""
    return ratio in NO_RATIO or len(set(ratio.split(":"))) == 1


def rate_of(value):
    """Frames a second as a package gives them, a ratio ('24000/1001') or a decimal ('23.976'), None for neither."""
    step = frame_step_of({"avg_frame_rate": value})
    if step is not None:
        return 1 / step
    return float(value) if isinstance(value, str) and re.fullmatch(r"[0-9]{1,6}(\.[0-9]{1,9})?", value) and float(value) > 0 else None


def sound_length(st, plan):
    """How far after the start of the picture (plan's) a sound of a probe ends, in seconds, or None where the probe says
    nothing of its own length: its start and duration, else the longest DURATION tag Matroska gives it (h:mm:ss), which
    counts from the start of the file and is taken whole. A tag of 0 is one nobody filled in, and one that can't be read
    hides none that can: a picture's have to be read all (tag_end), as its end is moved by them; a sound's only say more."""
    length = gate_seconds(st.get("duration"))
    if length is not None and length > 0:
        start = gate_seconds(st.get("start_time"))
        return (plan["start"] if start is None else start) + length - plan["start"]
    ends = []
    for k, v in gate_dict(st.get("tags")).items():
        if str(k).lower().startswith("duration"):
            m = re.fullmatch(r"([0-9]{1,6}):([0-9]{2}):([0-9]{2}(?:\.[0-9]{1,12})?)", v) if isinstance(v, str) else None
            if m:
                ends.append(int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3)))
    return max((x for x in ends if x > 0), default=None)


def lengths_of(record, probe):
    """(picture, {index of a sound: its length}, file, tolerance) of an original in seconds: the plan's span of its
    picture, each of its sounds (sound_length; one the probe gives no length, or that ends before the picture starts, is as
    long as the file), the longest of
    those and what the container says, and how far a package may be off (caption_tolerance). None without a plan."""
    plan = plan_of(probe, gate_dict(gate_dict(record).get("container")).get("durationMs"), gate_dict(record).get("file"))
    if plan is None:
        return None
    picture = plan["end"] - plan["start"]
    whole = max(picture, gate_seconds(gate_dict(probe.get("format")).get("duration")) or 0)
    sounds = {gate_count(st.get("index")): sound_length(st, plan) for st in gate_list(probe.get("streams"))
              if isinstance(st, dict) and st.get("codec_type") == "audio"}
    sounds = {i: whole if n is None or n <= 0 else n for i, n in sounds.items()}
    return picture, sounds, max([whole, *sounds.values()]), caption_tolerance(plan)


def rendition_lasts(rendition, least, most, slack):
    """Whether a rendition of a package has segments, and its last ends (durationMs) from least to most seconds after its
    start, within slack."""
    ends = gate_number(rendition.get("durationMs"))
    return ends is not None and (gate_count(rendition.get("segments")) or 0) > 0 and least - slack <= ends / 1000 <= most + slack


def sounds_end(of):
    """{index of a sound: where it ends} in a package of the originals of lengths_of, joined in their order: in the last of
    them that has it, behind the whole length of each before it."""
    ends, before = {}, 0
    for _, sounds, whole, _ in of:
        ends.update({i: before + n for i, n in sounds.items()})
        before += whole
    return ends


def length_lost(records, probes, package):
    """Why the package of a version isn't as long as its originals, or None: the length it states, the end of its top video
    rendition's last segment, and of every rendition of a sound of theirs, are the originals' own (lengths_of), of
    several joined in their order, each behind the whole of the one before, its longest stream: the picture ends where the
    last one's does, a sound where it does in the last that has it (sounds_end), within the tolerance of each. A length
    that is missing, 0 or can't be read is not."""
    of = [lengths_of(r, p) for r, p in zip(records, probes)]
    if not of or None in of:
        return "how long the original is can't be told"
    whole, slack = (sum(x[i] for x in of) for i in (2, 3))
    picture, sounds = whole - of[-1][2] + of[-1][0], sounds_end(of)
    length = gate_number(package.get("durationMs"))
    if length is None or not picture - slack <= length / 1000 <= whole + slack \
            or length / 1000 < max([picture, *sounds.values()]) - slack:
        return f"the package says it is {package.get('durationMs')!r} ms long, the original is {whole:.3f} s"
    ren = gate_dict(package.get("renditions"))
    top = gate_dict(next(iter(gate_list(ren.get("video"))), None))
    if not rendition_lasts(top, picture, whole, slack):
        return f"its top video rendition does not say that it lasts to the end ({top.get('durationMs')!r} ms)"
    for a in map(gate_dict, gate_list(ren.get("audio")) + gate_list(ren.get("audioSurround"))):
        i = gate_count(a.get("sourceStreamIndex"))
        if i in sounds and not rendition_lasts(a, sounds[i], whole, slack):
            return f"its rendition of sound {i} does not say that it lasts to the end ({a.get('durationMs')!r} ms)"
    return None


def of_original(x, source, several):
    """Whether a rendition, a script or a font of a package is of the original source: it names it (sourceIds), or names none where
    there is one original alone (several false)."""
    return source in gate_list(x.get("sourceIds")) or not several and "sourceIds" not in x


def renditions_of(st, package, source, several):
    """(the renditions a package has of a sound or a subtitle st of an original's probe, those of them in its language), a language
    the original doesn't tell being any: of its stream (sourceStreamIndex) and of that original (of_original). A subtitle made from a
    file beside the original is of no stream."""
    ren, i, told = gate_dict(package.get("renditions")), gate_count(st.get("index")), lang(gate_dict(st.get("tags")).get("language"))[0]
    entries = gate_list(ren.get("audio")) + gate_list(ren.get("audioSurround")) if st.get("codec_type") == "audio" \
        else [x for x in gate_list(package.get("subtitles")) if "fromSidecar" not in gate_dict(x)]
    of = [x for x in map(gate_dict, entries) if i is not None and gate_count(x.get("sourceStreamIndex")) == i and of_original(x, source, several)]
    return of, [x for x in of if told in (None, "und") or lang(x.get("language"))[0] == told]


def scripts_of(entries, source, several):
    """The scripts the subtitles entries of a package keep beside them (styled) of the original source: each a file, in one of
    STYLED_FORMATS."""
    return [x for x in (gate_dict(y.get("styled")) for y in entries) if isinstance(x.get("path"), str) and x["path"].strip()
            and x.get("format") in STYLED_FORMATS and of_original(x, source, several)]


def as_form(x, pictures):
    """Whether a subtitle of a package is one of pictures, where pictures says so, or one of text."""
    return isinstance(x.get("format"), str) and (x["format"] in IMAGE_FORMATS) == pictures


def tracks_lost(probe, package, source=None, several=False):
    """The streams of an original its package has none of, {key: why}, each by its index in the probe. A sound or a
    subtitle needs a rendition that names it (sourceStreamIndex), in its language where it has one, a sound with as many
    channels, a subtitle of pictures as pictures and one of text as text; a subtitle made from a file beside the
    original, or attached, stands for no stream. A styled subtitle needs its script beside that (styled), and a font its
    file, each by the same index. An attachment that is no font, a cover, and a stream of data but an MP4's chapter track
    have no place in a package.

    source is the original's sourceId, and several whether the package is made of more than it: each of them has a stream
    of that index then, and another sound or subtitle there, perhaps. So the key names the original too (audioTrack:<sourceId>:3),
    and a rendition of a sound, a subtitle, a script and a font each have to say which of them they are of (sourceIds): all whose
    stream was joined in it, or the one it was taken from."""
    found, out = {}, {}
    named = lambda x: isinstance(x.get("path"), str) and bool(x["path"].strip())  # noqa: E731
    for st in map(gate_dict, gate_list(gate_dict(probe).get("streams"))):
        i, kind, codec = gate_count(st.get("index")), st.get("codec_type"), st.get("codec_name")
        told, facts = lang(gate_dict(st.get("tags")).get("language"))[0], probe_facts(st)
        of, same = renditions_of(st, package, source, several)
        if kind == "audio":
            most, had = most_channels(same), gate_digits(st.get("channels"))
            if not same:
                found["audioTrack", i] = f"no rendition is of sound {i} ({codec}, {told})"
            elif not had or most is None or most < had:
                found["audioChannels", i] = f"sound {i} has {had or 'an untold number of'} channels, its renditions {most} at most"
        elif kind == "subtitle":
            pictures = subtitle_form(codec) == "image"
            if not any(as_form(x, pictures) for x in same):
                found["subtitleTrack", i] = f"no subtitle is of stream {i} ({codec}, {told}), as {'pictures' if pictures else 'text'}"
            if facts["styled"] and not scripts_of(of, source, several):
                found["styledSubtitle", i] = f"no subtitle keeps the script of the styled stream {i} ({codec}, {told})"
        elif kind == "attachment" and facts["font"]:
            if i is None or not any(gate_count(x.get("sourceStreamIndex")) == i and named(x) and of_original(x, source, several)
                                    for x in map(gate_dict, gate_list(package.get("fonts")))):
                found["font", i] = f"no font file is of attachment {i} ({codec})"
        elif kind == "attachment" or kind == "video" and attached_picture(st):
            found["attachment", i] = f"attachment {i} ({codec}) is no font, and in no package"
        elif kind not in ("video", "attachment") and not chapter_track(st, probe):
            found["dataStream", i] = f"stream {i} ({kind}, {codec}) is in no package"
    for (key, i), why in found.items():
        out[f"{key}:{source}:{i}" if several else f"{key}:{i}"] = why
    return out


def frame_lost(frame):
    """What the first frame of an original's picture has (frame, of frames_told) that no package keeps, {key: why}: Dolby Vision, two views, HDR10+,
    and side data that is on no list (FRAME_SIDE_DATA)."""
    out = {key: f"its first frame has {what}, which no package does" for key, has, what in (
        ("dolbyVision", dolby_vision, "Dolby Vision"), ("stereo3d", stereo3d, "a word of two views"), ("hdr10Plus", probe_hdr10plus, "HDR10+")) if has(frame)}
    other = [kind or "without a name" for kind, _ in side_data(frame) if kind not in FRAME_SIDE_DATA]
    if other:
        out["pictureMetadata"] = f"its first frame has what no package keeps: {', '.join(other)}"
    return out


def top_step_of(film, container):
    """One over the frame rate the top rendition of a package is held to (frameRate), None where the probe of the original
    (film, its picture) doesn't tell it. It is the plan's frame step (frame_step_of), the average, where the probe's two rates
    agree within RATE_SLACK. An r_frame_rate above the average is the one: the original's rate varies, and a package at the
    average may have fewer pictures than its fastest part. An original whose probe says no r_frame_rate is not known to have one
    rate.

    An r_frame_rate below the average by more than RATE_SLACK doesn't tell the rate either: ffprobe takes it from the pictures
    at the start, so a file that gets faster later has the slower rate there, and no rate is known that keeps its pictures.
    Only where the average has no more than one picture more than r_frame_rate holds in the length of the stream (its duration,
    which the probe then has to say) is it one rate: a last picture that lasts shorter than the others, and times rounded to
    milliseconds, leave that much in a short file.

    MPEG-1 alone has, at one rate, an r_frame_rate of twice it in a transport and a program stream (container, the probe's
    format_name): ffprobe takes it there from the rate the stream states, and counts fields. MPEG-1 has neither field pictures
    nor repeated fields, so exactly twice the average is one rate. In any other container it is read as any codec's."""
    step, fastest = frame_step_of(film), frame_step_of({"avg_frame_rate": film.get("r_frame_rate")})
    if step is None or fastest is None:
        return None
    streamed = film.get("codec_name") == "mpeg1video" and container in CONTAINERS[2:4]
    if streamed and abs(step / fastest - 2) <= 2 * RATE_SLACK:
        return step
    if step > fastest * (1 + RATE_SLACK):
        return fastest
    if fastest > step * (1 + RATE_SLACK):
        seconds = gate_seconds(film.get("duration"))
        if seconds is None or seconds <= 0 or seconds * (1 / step - 1 / fastest) > 1 + RATE_SLACK:
            return None
    return step


def picture_lost(probe, package, frames=()):
    """What the top video rendition of a package doesn't have as the original's picture does, {key: why}: its frame rate
    (frameRate, top_step_of), which is no higher either, as frames that were made up or a wrong count are no picture of it; its width as
    shown (maxVideoWidth) and its range (videoRange), by its probe and its first frame (frames, of frames_told: one for each scan that
    read it, None for one that doesn't say). What either doesn't say is lost. So is the HDR10 metadata of a picture in PQ whose
    probe lists none, or of one whose first frame has it (hdr10Metadata), as it may lie in the stream alone, unless the package says that
    it has it (says_hdr10); and what picture_unseen and frame_lost name.

    The package's picture has the original's shape, width to height as shown, but for WIDTH_SLACK of each side, and the original's own is
    the one its probe says it is shown in (display_aspect_ratio), where it says one: maxVideoWidth.

    Where the original's samples are not square the package states the ratio of its own (sampleAspectRatio, 1:1 where they
    were made square): one that says nothing may be shown too narrow or too wide. And it is no wider than its height allows
    then, as a width that was written as shown would count the ratio twice."""
    film, out = film_of(probe), {}
    if film is None:
        return out
    top = gate_dict(next(iter(gate_list(gate_dict(package.get("renditions")).get("video"))), None))
    step, rate = top_step_of(film, gate_dict(gate_dict(probe).get("format")).get("format_name")), rate_of(top.get("frameRate"))
    if step is None or rate is None or not 1 - RATE_SLACK <= rate * step <= 1 + RATE_SLACK:
        out["frameRate"] = (f"the original has {film.get('avg_frame_rate')} frames a second, its r_frame_rate is "
                            f"{film.get('r_frame_rate')}, its package has {top.get('frameRate')!r}")
    told, ratio, shown = film.get("sample_aspect_ratio"), top.get("sampleAspectRatio"), film.get("display_aspect_ratio")
    had, has = shown_width(film.get("width"), told), shown_width(top.get("width"), ratio)
    high, less = gate_count(film.get("height")), gate_count(top.get("height"))
    if had is None or has is None or has + WIDTH_SLACK < had:
        out["maxVideoWidth"] = f"the original is shown {had} wide, its package {has}"
    elif not square(told) and (ratio in NO_RATIO or not high or not less or has * high > (had + WIDTH_SLACK) * less):
        out["maxVideoWidth"] = f"the original's samples are {told}, {had} x {high} as shown, its package's {ratio!r}, {has} x {less}"
    elif not high or not less or has * high > (had + WIDTH_SLACK) * (less + WIDTH_SLACK) or had * less > (has + WIDTH_SLACK) * (high + WIDTH_SLACK):
        out["maxVideoWidth"] = f"the original is shown {had} x {high}, its package {has} x {less}: another shape"
    elif shown not in NO_RATIO and abs((shown_width(high, shown) or 0) - had) > WIDTH_SLACK:
        out["maxVideoWidth"] = f"the original's samples are {told}, {had} x {high} as shown, and its probe says it is shown {shown}"
    seen = [x for x in frames if x]
    light = video_range(film, seen)
    if light is None or top.get("videoRange") != light:
        out["videoRange"] = f"the original's range is {light or 'not told'}, its package's {top.get('videoRange') or 'not told'}"
    elif len(seen) < len(frames):
        out["videoRange"] = "whether its first frame is of the range its probe says is not known: the scan of its packets doesn't say it"
    videos = [x for x in gate_list(gate_dict(package.get("renditions")).get("video")) if isinstance(x, dict)]
    if any(map(lit, seen)) and not says_hdr10(videos):
        out["hdr10Metadata"] = "its first frame has HDR10 metadata, and its package doesn't say that it has it"
    elif light == "PQ" and not probe_facts(film)["hdr10Metadata"] and not says_hdr10(videos):
        out["hdr10Metadata"] = "whether its picture has HDR10 metadata is not known: its probe lists none, which may lie in the stream alone"
    out.update(picture_unseen(film))
    for frame in seen:
        for key, why in frame_lost(frame).items():
            out.setdefault(key, why)
    return out


def picture_of_another(probes, package):
    """Why the top video rendition of a package is not known to be made of its originals' film, or None: it names the stream it was
    made of (sourceStreamIndex), and that is the film's (film_of) in every one of them. A cover's, or no stream at all, is a
    picture of who knows what."""
    top = gate_dict(next(iter(gate_list(gate_dict(package.get("renditions")).get("video"))), None))
    made = gate_count(top.get("sourceStreamIndex"))
    for film in filter(None, map(film_of, probes)):
        if made is None or made != gate_count(film.get("index")):
            return f"its top video rendition is made of stream {top.get('sourceStreamIndex')!r}, and the original's film is stream {film.get('index')!r}"
    return None


def copied_picture(package):
    """Why the picture of a package is not known to be an encode of its original's, or None: the encoder of its top video
    rendition is none of ENCODERS - copy, one not known here, or none given."""
    top = gate_dict(next(iter(gate_list(gate_dict(package.get("renditions")).get("video"))), None))
    return None if top.get("encoder") in ENCODERS else \
        f"its top video rendition is not known to be encoded (encoder {top.get('encoder')!r}): nothing proves a copy whole"


def sources_unnamed(version, records, package):
    """Why the originals of a version are not known to be the ones its package was made of, or None: records are those of
    the sources the version names (sourceIds), each once and in its order; and a package of more than one names them all
    itself (its sourceIds, the same in the same order), as one made of the first file alone looks no different. One of one
    original names it, or its own scan names the file that was read (verified) and that is it: by neither it may be made
    of any file, whatever another package of the title proves. What it names it is held to, both."""
    ids = gate_dict(version).get("sourceIds")
    if not isinstance(ids, list) or not ids or not all(isinstance(i, str) and i for i in ids) or len(set(ids)) < len(ids):
        return "the originals its version was made from can't be read"
    if [gate_dict(r).get("sourceId") for r in records] != ids:
        return "the source records are not those its version names"
    if isinstance(package, dict) and (len(ids) > 1 or "sourceIds" in package) and package.get("sourceIds") != ids:
        return f"the version is made of {len(ids)} originals, and its package does not say that it is made of them"
    read = gate_dict(gate_dict(gate_dict(package).get("scan")).get("verified"))
    if ("qh1" in read or "sizeBytes" in read) and file_told(read) not in [file_recorded(gate_dict(r).get("file")) for r in records]:
        return "the file its package's scan read is none of the version's originals"
    if isinstance(package, dict) and "sourceIds" not in package and None in file_told(read):
        return "its package does not say what it was made of: neither its sources nor the file its scan read"
    return None


def chapters_lost(version, probes):
    """Why chapters of the originals are lost, or None: the version keeps the marks (chapters), and has fewer of them than
    the files, marks at one time counted once on either side. The chapter track of an MP4 is on the closed lists because of
    them."""
    had = sum(len({str(gate_dict(c).get("start_time", f"no time {n}")) for n, c in enumerate(gate_list(gate_dict(p).get("chapters")))}) for p in probes)
    kept = len({gate_count(gate_dict(c).get("startMs")) for c in gate_list(gate_dict(version).get("chapters"))} - {None})
    return f"the originals have {had} chapters, the version keeps {kept}" if kept < had else None


def chapters_hidden(probe, scans):
    """Why the probe of an original is not known to list all chapters of its file, or None: a scan of its packets that tells none
    (scans) counts the chapters a Matroska file holds (chapters), and it is another number, or no scan says it. A probe lists
    those of one time once and none in a chapter, and no field here says which edition one is of: none of them is in the
    version's record. A person may accept that, by the key chapters."""
    if gate_dict(gate_dict(probe).get("format")).get("format_name") != CONTAINERS[0]:
        return None
    listed = len(gate_list(probe.get("chapters")))
    held = next((x.get("chapters") for x in scans if x.get("chapters") != listed), listed)
    if held is None:
        return "how many chapters its file holds is not told by the scan of its packets"
    return None if held == listed else f"its file holds {held} chapters and its probe lists {listed}: it has more than one edition of them, chapters in a chapter, two at one time or some no probe reads"


def probe_hdr10plus(st):
    """Whether a probe's video stream lists the metadata of HDR10+ (SMPTE ST 2094-40)."""
    return any("2094-40" in kind for kind, _ in side_data(st))


def light_lost(record, probe, plan, scans):
    """Why the HDR10+ of an original's picture is lost, or None: its probe or a scan of its packets says it has it, or its
    range is PQ or not known and no scan that tells none looked for it and found none (hdr10plus). A probe seldom lists it, as
    it lies in the packets, and no package carries it. A picture in SDR or HLG has none but where something says so."""
    film = film_of(probe)
    if film is None:
        return None
    said = [gate_dict(x)["hdr10plus"] for x in scans if "hdr10plus" in gate_dict(x)]
    hdr = gate_dict(gate_dict(picture_of(gate_dict(record).get("streams"))).get("hdr"))
    if probe_hdr10plus(film) or hdr.get("format") == "hdr10plus" or any(x is not False for x in said):
        return "its picture carries HDR10+, which no package does"
    if video_range(film) in ("SDR", "HLG") or any(scan_tells_none(x, plan) for x in scans):
        return None
    return "whether its picture carries HDR10+ is not known: no scan of its packets looked for it"


def bytes_differ(plan, scans, packages):
    """Why the scan of an original's packets and the read-through of its frames are not known to be of the same bytes, or
    None: the scans that tell none give one sha256 of the whole file, and a package of the title whose read-through
    proves its frames whole (frames_proven) gives the same. None too where no scan tells none, or no package proves them:
    closedCaptions and interlaced hold it then."""
    seen = {x["sha256"] for x in scans if scan_tells_none(x, plan)}
    read = {gate_dict(gate_dict(k.get("scan")).get("verified")).get("sha256") for k in packages if frames_proven(k, plan)}
    return "its caption scan and the read-through of its frames read other bytes: their sha256 differ" \
        if len(seen) > 1 or seen and read and not seen & read else None


def file_unseen(probe):
    """What the probe of an original says of its file that can't be held to a package, {key: why}: a sound of which it isn't known whether
    it is lossless (losslessAudio, sound_told), and more than one programme, or no count of them (programs): a package is of one."""
    out, many = {}, gate_digits(gate_dict(gate_dict(probe).get("format")).get("nb_programs"))
    for st in map(gate_dict, gate_list(gate_dict(probe).get("streams"))):
        if st.get("codec_type") == "audio" and not sound_told(st.get("codec_name"), st.get("profile")):
            out["losslessAudio"] = f"whether sound {st.get('index')} ({st.get('codec_name')}, {st.get('profile')}) is lossless is not known"
    listed = len(gate_list(gate_dict(probe).get("programs")))
    if many is None or max(many, listed) > 1:
        out["programs"] = f"the file has {'an untold number of' if many is None else max(many, listed)} programmes, and a package is of one"
    return out


# How many milliseconds a sound may start earlier or later in a package than in its original, against the picture, by either of two readings:
# with the samples the original's codec put in front of it and without them. Which of the two a package was made of goes by the release of
# ffmpeg that read the original, so a right package has all of them between the two (AC-3 and E-AC-3 5 ms, Opus 7, MP3 23, AAC 21 at 48 kHz
# and 43 at 24 kHz, HE-AAC 44 at 48 kHz, and 88 at 24 kHz, which is always kept), and a millisecond of rounding on either side. 50 lies just
# above that, and is hardly more than one picture of a film (42 ms). The defect known counts the delay of reordered pictures on one side alone, two pictures as a rule: 83 ms at 24
# pictures a second, 80 at 25, 67 at 29.97, all seen. Above 40 pictures a second two are less, 40 ms at 50 and 33 at 60, and aren't.
SOUND_APART_MS = 50
# How many pictures the top rendition of a package may have fewer, or more, than each original: one at either end, which one decoder hands on
# and another doesn't, as the last of a file cut off. One that is lost elsewhere counts for one of them.
PICTURE_ENDS = 2
# How many cues of a text subtitle may have no text left: so many, or this share of them. A file has a few lines of nothing but a tag or a
# space, and each of them is a cue; a conversion that lost the text leaves many of them so, or all.
EMPTY_CUES, EMPTY_SHARE = 2, 0.02


def gate_whole(v):
    """v where it is a whole number of either sign, no boolean, and none a signed 64-bit one can't hold, else None."""
    return v if isinstance(v, int) and not isinstance(v, bool) and abs(v) <= GATE_COUNT_MAX else None


def sound_shifted(probes, package, starts):
    """Why a sound of a package is not known to start where it does in its original, or None: of every rendition of it, where it starts after
    the top video rendition (startMs of both) is where the sound starts after the picture in the original by the scan of its packets (starts:
    starts_told of the first original), within SOUND_APART_MS, by the time of its first packet and by that behind the samples its codec put in
    front of it, both, as a reader of the file may count them or not, and by every scan there is. A start neither says is not known; a probe's start_time says none, as it may be
    filled in with another stream's. Where no scan of the original tells none, closedCaptions keeps it, and only a number the package doesn't
    give is named. Of several originals the first alone has a start in the package; where a
    later one has a sound, nothing says where that one starts, and it is not known. A sound without a rendition is audioTrack's."""
    streams = [[st for st in map(gate_dict, gate_list(gate_dict(p).get("streams"))) if st.get("codec_type") == "audio"] for p in probes]
    if any(streams[1:]):
        return "it is made of several originals, and nothing says where the sound of a later one starts in it"
    film, ren = film_of(probes[0]) if streams else None, gate_dict(package.get("renditions"))
    if film is None:
        return None
    shown = gate_dict(next(iter(gate_list(ren.get("video"))), None)).get("startMs")
    for st in streams[0]:
        i = gate_count(st.get("index"))
        for a in map(gate_dict, gate_list(ren.get("audio")) + gate_list(ren.get("audioSurround"))):
            if i is None or gate_count(a.get("sourceStreamIndex")) != i:
                continue
            if None in (gate_whole(shown), gate_whole(a.get("startMs"))):
                return f"its package does not say where its picture and its sound {i} start (startMs {shown!r} and {a.get('startMs')!r})"
            for told in starts or ():
                (picture, _), (sound, before) = told.get(gate_count(film.get("index")), (None, None)), told.get(i, (None, None))
                if None in (picture, sound, before):
                    return f"where sound {i} starts in the original, or its picture, is not told by the scan of its packets"
                apart, skipped = max(((a["startMs"] - shown - round((sound + x - picture) * 1000, 3), x) for x in (0, before)), key=lambda x: abs(x[0]))
                if abs(apart) > SOUND_APART_MS:
                    return f"sound {i} starts {abs(apart):.0f} ms {'later' if apart > 0 else 'earlier'} against the picture than in the original" + (
                        f", where the {before * 1000:.0f} ms its codec put in front of it are {'left out' if skipped else 'heard'}" if before else "")
    return None


def pictures_lost(records, probes, package, packages):
    """Why the top video rendition of a package is not known to have every picture of its originals, or None: it says how many it has
    (pictures), and they are those a read-through of each original counted (verified, of a package of the title that proves it whole
    frames: frames_proven) but its leading pictures, which no decoder gives; or as many of them as its frame rate has, where that is lower (frameRate names that).
    Not more either, but for those that fill the length of the original at that rate: a gap is filled with held pictures, and a
    varying rate may be made even. PICTURE_ENDS for each original on either side. Without such a read-through the count is not compared: interlaced
    keeps the original then."""
    top = gate_dict(next(iter(gate_list(gate_dict(package.get("renditions")).get("video"))), None))
    has, rate = gate_count(top.get("pictures")), rate_of(top.get("frameRate"))
    if has is None:
        return f"its package does not say how many pictures its top video rendition has (pictures {top.get('pictures')!r})"
    had, least, lasts = 0, 0, 0
    for record, probe in zip(records, probes):
        plan = plan_of(probe, gate_dict(gate_dict(record).get("container")).get("durationMs"), gate_dict(record).get("file"))
        read = [k["scan"]["verified"] for k in packages if frames_proven(k, plan)]
        if not read:
            return None
        counted, share = max(v["packets"] - v["leading"] for v in read), 1 if rate is None else rate * plan["step"]
        had, least = had + counted, least + counted * (share if share < 1 - RATE_SLACK else 1)
        lasts += lengths_of(record, probe)[2] + caption_tolerance(plan)
    ends = PICTURE_ENDS * len(records)
    if not least - ends <= has <= max(had, lasts * (rate or 0)) + ends:
        return f"its top video rendition has {has} pictures, the original {had}"
    return None


def lines_told(scans):
    """{index of a subtitle stream of an original: how many of its packets hold a line or a picture} as the scans of its packets that tell none
    (scan_tells_none) say it (subtitles), the most where they differ, None where one can't count them. None where there is no such scan."""
    told = {}
    for x in (x for scan in scans for x in scan.get("subtitles", ())):
        told.setdefault(x["index"], []).append(x["events"])
    return {i: None if None in n else max(n) for i, n in told.items()} if scans else None


def starts_told(scans):
    """What each scan of an original's packets that tells none (scan_tells_none) says of its starts, a list of {index of the picture or a
    sound: (when its first packet is, how long the samples in front of it are), in seconds, None each where it isn't told}: a sound has to be in step
    by every one of them. None where there is no such scan."""
    return [{x["index"]: (gate_number(x["at"]), gate_number(x["priming"])) for x in scan["starts"]} for scan in scans] or None


def cues_short(x, text, read, had):
    """Why a subtitle of a package, or its script (x), is not known to have the lines of the original's stream, or None. It says how many it
    has (cues) and, of text (text), a script too, how many of them have none left (emptyCues). read is whether the original's packets were read, and had how many
    lines they hold, None where they weren't counted: x has no fewer - more are none lost, as where a line was split -, and at most
    EMPTY_CUES or EMPTY_SHARE of them without text, and not all."""
    cues, empty = gate_count(x.get("cues")), gate_count(x.get("emptyCues"))
    if read and had == 0:
        return None
    if cues is None or text and empty is None:
        return f"does not say how many lines it has (cues {x.get('cues')!r}" + (f", emptyCues {x.get('emptyCues')!r})" if text else ")")
    if not read:
        return None
    if had is None:
        return "can't be held to the original: no scan of its packets counted its lines"
    if cues < had:
        return f"has {cues} lines, the original {had}"
    if text and (empty > max(EMPTY_CUES, EMPTY_SHARE * cues) or empty >= cues):
        return f"has {empty} lines without text, of {cues}"
    return None


def cues_lost(ids, probes, package, lines):
    """The subtitles of a package that are not known to have every line of their stream, {key: why}, by its index, as tracks_lost names one
    (subtitleCues:2, or with its original, subtitleCues:<sourceId>:2). ids are the originals' sourceIds, probes their probes and lines
    what the scans of their packets counted (lines_told), one for each. One of the renditions of a stream has to have them (cues_short), of the
    pictures as pictures and the text as text; of a styled stream its script, where the package keeps it. One of several originals has the
    lines of each it is of. A stream without a rendition is subtitleTrack's. Where no scan of the original tells none, closedCaptions keeps
    it, and only a number the package doesn't give is named."""
    out, several = {}, len(ids) > 1
    streams = [[st for st in map(gate_dict, gate_list(gate_dict(p).get("streams"))) if st.get("codec_type") == "subtitle"] for p in probes]
    for n, source in enumerate(ids[:len(streams)]):
        for st in streams[n]:
            i, pictures, whys = gate_count(st.get("index")), subtitle_form(st.get("codec_name")) == "image", []
            of, same = renditions_of(st, package, source, several)
            scripts = scripts_of(of, source, several) if probe_facts(st)["styled"] else []
            for x in scripts or [x for x in same if as_form(x, pictures)]:
                also = [m for m, of_m in enumerate(streams) if ids[m:m + 1] and ids[m] in gate_list(x.get("sourceIds")) and any(gate_count(s.get("index")) == i for s in of_m)]
                counted = [told for m, told in enumerate(lines) if m == n or m in also]
                read = bool(counted) and None not in counted
                events = [c.get(i) for c in counted] if read else []
                whys.append(cues_short(x, not pictures, read, None if None in events else sum(events)))
            if whys and None not in whys:
                out[f"subtitleCues:{source}:{i}" if several else f"subtitleCues:{i}"] = f"its {'script' if scripts else 'subtitle'} of stream {i} {whys[0]}"
    return out


def compared(records, probes, package, frames=(), packages=(), lines=(), starts=()):
    """What a version's package has less of than its originals beyond what the essences say, {key: why}: the length
    (duration, which no deletion accepts, nor a picture that is a copy, copiedPicture, or of another stream, sources), where its sounds start
    (soundStart: sound_shifted) and how many pictures it has (pictures: pictures_lost), neither accepted either, the
    picture (picture_lost), each stream by itself (tracks_lost), the lines of its subtitles (cues_lost) and what the probe says of the file (file_unseen). records
    are the source records, probes the kept probe of each and frames what its first frame says (frames_told), a list for each, packages the
    package records of every version of the title, lines what the scans counted of each original's subtitles (lines_told) and starts when they
    say its picture and its sounds start (starts_told). What is not compared, on purpose, and so not named, is the
    README's list ("What the gate does not compare"). Nothing without a package: package holds then."""
    if not isinstance(package, dict):
        return {}
    out, why = {}, length_lost(records, probes, package)
    if why:
        out["duration"] = why
    why = copied_picture(package)
    if why:
        out["copiedPicture"] = why
    for key, why in (("sources", picture_of_another(probes, package)), ("soundStart", sound_shifted(probes[:len(records)], package, starts[0] if starts else None)),
                     ("pictures", pictures_lost(records, probes, package, packages))):
        if why:
            out[key] = why
    out.update(cues_lost([gate_dict(r).get("sourceId") for r in records], probes, package, lines))
    for n, (record, probe) in enumerate(zip(records, probes)):
        for k, reason in {**picture_lost(probe, package, frames[n] if n < len(frames) else ()), **file_unseen(probe), **tracks_lost(
                probe, package, gate_dict(record).get("sourceId"), len(records) > 1)}.items():
            out.setdefault(k, reason)
    return out


def version_gate(version, sources, package, standing, packages=(), probes=(), reads=()):
    """What deleting the originals of a version costs, {key: why; None where the key says it itself}: the whole gate, which
    every reader asks, and which computes both sides itself. version is the version's record (None: none that can be
    read), sources the source records of the version, one for
    each source it names (None of one that can't be read), probes the probe kept of each and reads the reads
    (captionsRead) of its deletions, a list for each, both in the order of sources; package is the version's own
    package record (None: none, or none that can be read), standing what package_standing says of it, and packages the
    package records of every version of the title.

    What the originals carry is made of their records' streams and their probes (source_essence), as the reads tell it
    (essence_as_read), and what the package carries of its renditions, subtitles and fonts (package_essence): what is
    stated is only held to that. The losses are deletion_gate's, and those of a closer look at the length, the picture and
    each stream (compared), HDR10+ (hdr10Plus, light_lost) and the chapters the version keeps (chapters, chapters_lost) and the file holds beyond those
    its probe lists (chapters, chapters_hidden).
    NEVER_ACCEPTED are the keys no person's answer lets an original go by: gate_holds' two, held too where the caption scan
    and the read-through read other bytes (bytes_differ);
    records, where a record is not its probe's, or a stated essence is not what its record says (source_against,
    package_against); package, where the package does not stand (package_standing); duration, where it is not known to
    be as long as the original (length_lost); copiedPicture, where its picture is no known encoder's (copied_picture);
    sources, where it is not known to be made of every original of the version (sources_unnamed), or its picture of their film
    (picture_of_another); soundStart, where a sound is not known to start where it did (sound_shifted); pictures, where its picture is not
    known to have every picture of theirs (pictures_lost).

    It reads no file. Whoever deletes asks deletion_problems (in the record logic) right before it: whether the original's
    file is still the one that was read, and every file of the package still there with the bytes it was hashed with."""
    sources, probes, given = list(sources), list(probes), list(reads)
    probes += [None] * (len(sources) - len(probes))
    # reads that are no list are one that can't be read, and keep the original
    reads = [of if isinstance(of, list) else [of] for of in given] or [[] for _ in sources]
    held, essences, chapters, frames, lines, starts = gate_holds(sources, packages, probes, [r for of in reads for r in of]), [], [], [], [], []
    if len(probes) != len(sources) or len(reads) != len(sources):
        held["records"] = "its probes, or the reads of its deletions, are not one for each of its originals"
    for s, probe, of in zip(sources, probes, reads):
        why = source_against(s, probe)
        if why:
            held.setdefault("records", why)
        s = gate_dict(s)
        plan = plan_of(probe, gate_dict(s.get("container")).get("durationMs"), s.get("file"))
        carries = source_essence(s.get("streams"), gate_dict(probe).get("chapters"), record_off_list(s), plan)
        if carries.get("closedCaptionsKnown") is True and gate_dict(s.get("essence")).get("closedCaptionsKnown") is not True:
            held.setdefault("records", "the essence its record states does not know its closed captions, where its streams do")
        essences.append(essence_as_read(carries, of, plan))
        scans = [x["scan"] for x in (caption_read_of(picture_of(s.get("streams"))), *map(gate_dict, of)) if "scan" in x]
        told = [x for x in scans if scan_tells_none(x, plan)]
        chapters.append(chapters_hidden(probe, told))
        frames.append(frames_told(told))
        lines.append(lines_told(told))
        starts.append(starts_told(told))
        why = bytes_differ(plan, scans, packages)
        if why:
            for key in CARRIED_KEYS:
                held.setdefault(key, why)
        why = light_lost(s, probe, plan, scans)
        if why:
            held.setdefault("hdr10Plus", why)
    for key, why in (("sources", sources_unnamed(version, sources, package)), ("chapters", "; ".join(filter(None, [chapters_lost(version, probes), *chapters])))):
        if why:
            held.setdefault(key, why)
    alone = essences[0] if len(essences) == 1 else None
    streams = gate_dict(sources[0]).get("streams") if len(sources) == 1 else None
    if standing:
        held.setdefault("package", standing)
    if isinstance(package, dict):
        why = package_against(package, alone, streams)
        if why:
            held.setdefault("records", why)
    for k, why in compared(sources, probes, package, frames, packages, lines, starts).items():
        held.setdefault(k, why)
    said = {"closedCaptions": "its closed captions are carried" if any(e.get("closedCaptions") is True for e in essences)
            else "its closed captions are not known", "interlaced": "it is marked as fields"}
    return {k: held.get(k) or said.get(k) for k in deletion_gate(essences, package_essence(package, alone, streams), held)}


def deletion_gate(sources, package, held):
    """What the essences of a version's sources have that its package's has not, sorted: a part of version_gate, which
    computes them, and never the whole answer. Nothing records it, so every reader computes it the same way, and an
    original-deleted event accepts no more than it - never one of NEVER_ACCEPTED, which keep the original.

    sources are the essences of the version's sources (as their deletions' reads tell them: essence_as_read),
    package its package's, and held what gate_holds says of their records, each of its keys lost: required,
    as a reader that has only the essences reads neither the lists, the probes, the packages' scans nor the
    reads. An original whose closed captions are carried, or not known (closedCaptions not false, or
    closedCaptionsKnown not true), is kept - closedCaptions - whatever its package carries; an original in fields
    (interlaced not false) is kept - interlaced - whatever was done to make its package progressive. No source
    at all keeps both. A flag counts only as true or false: of an original anything but false may be carried, and of a
    package anything but true is not. A count of either side that is no number, or languages that are no list, can't be
    told kept: lost. A fact left out is one not known, and is read so."""
    lost = set()
    sources, package = [gate_dict(s) for s in sources], gate_dict(package)
    if not sources:
        lost |= {"closedCaptions", "interlaced"}
    for key in LOSS_FLAGS:
        if any(s.get(key) is not False for s in sources) and package.get(key) is not True:
            lost.add(key)
    if any(s.get("closedCaptions") is not False or s.get("closedCaptionsKnown") is not True for s in sources):
        lost.add("closedCaptions")
    if any(s.get("interlaced") is not False for s in sources):
        lost.add("interlaced")
    for key in LOSS_COUNTS:
        had = [gate_number(s.get(key)) for s in sources]
        kept = gate_number(package.get(key))
        if had and (kept is None or None in had or kept < max(had)):
            lost.add(key)
    for key in LOSS_LANGUAGES:
        kept = gate_list(package.get(key))
        lost |= {f"{key}:{x}" for s in sources for x in gate_list(s.get(key)) if x not in kept}
        if any(not isinstance(s.get(key), list) for s in sources):
            lost.add(f"{key}:unreadable")
    lost |= set(held)
    return sorted(lost)
# ==== the deletion gate, shared: end ====


# How long each read of a picture may take, in seconds: the plan's (CAPTION_BOUNDS, timeoutS).
CAPTION_TIMEOUT = CAPTION_BOUNDS["timeoutS"]


# ---------------------------------------------------------------- ffprobe
def have_ffprobe():
    return shutil.which("ffprobe") is not None


def ffprobe(path):
    """The verbatim probe of a file — ffprobe -show_format -show_streams -show_chapters, as JSON — or
    None. Reads headers only, so it is cheap even over NFS."""
    try:
        r = subprocess.run(["ffprobe", *FFPROBE_ARGS, path], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                           timeout=300)
        return json.loads(r.stdout) if r.returncode == 0 and r.stdout else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def ffprobe_version():
    try:
        r = subprocess.run(["ffprobe", "-version"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=30)
        return text(r.stdout.decode("utf-8", "replace").splitlines()[0]) if r.returncode == 0 else None
    except (OSError, IndexError, subprocess.SubprocessError):
        return None


def scrub_probe(probe: dict, library_name: str) -> dict:
    """The probe as a source folder keeps it, ffprobe.json: a copy of the tool's output with two edits
    and nothing else changed — format.filename is library_name, the name the library gives the
    original, not the path the tool read, and every key of format.tags that is title, in any case, is
    gone. Both could tell where the file came from. The probe passed in is left as it was."""
    out = copy.deepcopy(probe)
    fmt = out.get("format") if isinstance(out, dict) else None
    if isinstance(fmt, dict):
        fmt["filename"] = library_name
        tags = fmt.get("tags")
        if isinstance(tags, dict):
            for key in [k for k in tags if str(k).lower() == "title"]:
                del tags[key]
    return out


def fidelity(streams, container):
    """Whether a file was untouched or already a re-encode, with what says so."""
    v = next((x for x in streams if x["type"] == "video" and not x["dispositions"].get("attachedPic")), None)
    evidence = []
    if v and v.get("encoder"):
        evidence.append({"signal": "encoder-tag", "value": v["encoder"], "weight": 0.9})
    for key in ("writingApp", "muxingApp"):
        if container.get(key) and RE_ENCODE.search(container[key]):
            evidence.append({"signal": "container-title", "value": container[key], "weight": 0.5,
                             "note": key})
    for a in [x for x in streams if x["type"] == "audio"]:
        if (a.get("titleClaim") or {}).get("contradictsActual"):
            evidence.append({"signal": "codec-vs-title", "value": a.get("title"), "weight": 0.8})
    fingerprint = None
    if v:
        hdr = (v.get("hdr") or {}).get("format") or "sdr"
        fingerprint = "/".join(str(x) for x in [v.get("codec") or "?", (v.get("profile") or "?").lower(),
                                                f"{v.get('bitDepth') or '?'}bit", hdr,
                                                f"{v.get('width') or '?'}x{v.get('height') or '?'}"])
    return {"class": "derivative" if evidence else "unknown", "fingerprint": fingerprint, "evidence": evidence}


def probed(probe, heads=None, captions=None, signature=None, file=None):
    """What a probe found in a file, in the terms a source record and an extra share: its container,
    every stream, whether it was already a re-encode, its essence, and what of it is off the closed lists
    of how captions and fields are carried (offList, which a source record keeps). The container's title tag is
    not among them, in any case: it routinely names where the file came from. heads are the first bytes
    of the attachments the probe gives no role by itself, by stream index (attachment_heads),
    captions a picture's caption read, by stream index (caption_windows), and signature the scan of its
    packets for a caption signature, by stream index (caption_scan, or caption_signature); file is the record's file
    block ({sizeBytes, fixity: {qh1}}), which a scan is held to: without it none tells that there is nothing."""
    fmt = probe.get("format") or {}
    tags = {k: text(v) for k, v in (fmt.get("tags") or {}).items() if text(v) and str(k).lower() != "title"}
    streams = [norm_stream(s, (heads or {}).get(s.get("index")), (captions or {}).get(s.get("index")),
                           (signature or {}).get(s.get("index"))) for s in probe.get("streams") or []]
    infer_forced_by_size(streams)
    container = {"format": fmt.get("format_name") or "", "durationMs": record_duration_ms(probe),
                 "bitrate": num(fmt.get("bit_rate")), "title": None,
                 "muxingApp": tags.get("muxing_application") or tags.get("encoder"),
                 "writingApp": tags.get("writing_application"),
                 "creationTime": tags.get("creation_time"), "tags": tags}
    off = off_list(probe)
    essence = source_essence(streams, probe.get("chapters") or [], off, plan_of(probe, container["durationMs"], file))
    picture = picture_stream(probe)
    read = (captions or {}).get(picture["index"]) if picture is not None else None
    if picture is not None and picture["index"] in (captions or {}) \
            and windows_count_fields(read.get("windows") if isinstance(read, dict) else read):
        essence["interlaced"] = True
    return {"container": container, "streams": streams, "fidelity": fidelity(streams, container),
            "essence": essence, "offList": off}


def probe_chapters(probe):
    """The chapter marks a probe found in the file itself, on its timeline."""
    return [{"startMs": int(float(c.get("start_time", 0)) * 1000), "endMs": int(float(c.get("end_time", 0)) * 1000),
             "title": text((c.get("tags") or {}).get("title"))} for c in (probe or {}).get("chapters") or []]


# ---------------------------------------------------------------- the catalog's own words
def external_ids(entries, item_type):
    """The reference ids of an item from the catalog's [{source, externalId}], keyed as item.json and
    metadata.json key them. Returns (ids, notes): a source the format has no field for, and a TMDB id
    that is not a number, are dropped with a note, never renamed or guessed."""
    ids, notes = {}, []
    for e in entries or []:
        src, val = (e.get("source") or "").lower(), text(e.get("externalId"))
        if not val:
            continue
        if src in ("tmdb", "themoviedb"):
            ids["tmdbMovie" if item_type == "movie" else "tmdbTv"] = val
        elif src in ("tmdb-episode", "tmdbepisode"):
            if item_type == "episode":
                ids["tmdbEpisode"] = val
        elif src in ("tmdb-season", "tmdbseason"):
            if item_type != "movie":
                ids["tmdbSeason"] = val
        elif src == "imdb" and re.fullmatch(r"tt[0-9]+", val):
            ids["imdb"] = val
        elif src == "tvdb" and re.fullmatch(r"[0-9]+", val):
            ids["tvdb"] = val
        else:
            notes.append(f"external id source {src!r} has no v2 field, dropped")
    for key in ("tmdbMovie", "tmdbTv", "tmdbSeason", "tmdbEpisode"):
        if key in ids and not re.fullmatch(r"[0-9]+", ids[key]):
            notes.append(f"{key} {ids[key]!r} is not a number, dropped")
            del ids[key]
    return ids, notes


def chapter_marks(rows):
    """The catalog's chapter rows ({startMs, endMs, title, ordinal}) as marks on the version's
    timeline, in their order; a row without a start is no mark."""
    chapters = [c for c in (rows or []) if c.get("startMs") is not None]
    return [{"startMs": int(c["startMs"]), "endMs": int(c.get("endMs") or c["startMs"]), "title": text(c.get("title"))}
            for c in sorted(chapters, key=lambda c: c.get("ordinal") or 0)]


def segments(rows):
    """The catalog's detected ranges ({kind, startMs, endMs, source, confidence, label}) as a version
    keeps them: the detector that found each, and a kind the format does not know as 'other', labelled
    with the catalog's own kind."""
    out = []
    for s in rows or []:
        kind = (s.get("kind") or "other").lower()
        known = kind in SEGMENT_KINDS
        out.append({"kind": kind if known else "other", "startMs": int(s["startMs"]),
                    "endMs": int(s.get("endMs") or s["startMs"]), "detector": text(s.get("source")),
                    "confidence": s["confidence"] if isinstance(s.get("confidence"), (int, float)) else None,
                    "label": text(s.get("label")) if known else (text(kind) or text(s.get("label")))})
    return out


# ---------------------------------------------------------------- sources/<sourceId>/
def sidecar_language(raw):
    """A sidecar's language as the catalog's row has it, when the format can hold that code, and its
    BCP 47 code otherwise; None when the row names none."""
    r = str(raw or "").strip().lower()
    if not r:
        return None
    return r if LANGUAGE_RE.match(r) else lang(r)[0]


def sidecar_entry(source_id, n, path, arrival_name, language=None, forced=False):
    """One sidecars[] entry of a source record: the copy of the nth subtitle file that came with the
    original (n from 1, in the order the catalog lists them), kept as sources/<sourceId>/<the name
    subtitle_copy_name() gives it> — path is that copy, or the file it is taken from, the same bytes —
    with its size and hash, its language as the catalog's row has it, whether it is forced or for the
    hard of hearing, as the name it arrived under or the catalog says (".forced." / ".sdh.", ".cc."
    in the name), and so what it is for. That name is read for what it says, and kept nowhere: the
    entry's file is where the copy goes."""
    low = arrival_name.lower()
    forced = bool(forced) or ".forced." in low
    hearing = bool(re.search(r"\.(sdh|cc)\.", low))
    ext = os.path.splitext(arrival_name)[1]
    return {"file": f"sources/{source_id}/{subtitle_copy_name(n, language, forced, hearing, ext)}",
            "kind": "subtitle", "format": ext.lower().lstrip(".") or None, "language": sidecar_language(language),
            "forced": forced, "hearingImpaired": hearing, "purpose": "forced" if forced else "sdh" if hearing else "dialogue",
            "sizeBytes": os.path.getsize(path), "sha256": sha_file(path)}


def source_record(source_id, name, size_bytes, *, taken_at, taken_by, library_path, qh1=None, mtime=None,
                  probe=None, probe_version=None, sidecars=(), note=None, covers=(), heads=None,
                  captions=None, signature=None):
    """sources/<sourceId>/source.json for one original, and the bytes of the ffprobe.json written
    beside it (None without a probe). Returns (record, probe bytes).

    name is the name the original arrived under, and library_path where it sat, relative to the
    arrivals it came through: the record reads what they claim — its labels, its numbering — and
    keeps neither, nor where the file came from; file.name is the name the library gives it,
    library_original_name(name). probe is the tool's output (ffprobe()), whose facts — container,
    streams, fidelity, essence — the record carries, and which is kept beside it with the two edits
    scrub_probe() makes. Without one the record carries the file's size and fixity alone, and
    probe.note says why. Without qh1 — an original already gone, so nothing could fingerprint it —
    the record has no fixity, which only a note that says why may excuse.

    covers, for a file that holds several episodes, is the item ids of the episodes it holds in
    episode order, the holder first — the episode whose folder keeps this source — as the database
    linked them; empty, as it is by default, for a file of one episode. It is written as given: the
    record logic does not read it from the name, whose numbering is only what the release claimed.

    heads are the first bytes of the attachments the probe gives no role by itself, by stream index, as
    attachment_heads() reads them from the original: an attachment that is a font by its signature alone
    is one in the record, and its stream says so (signature).

    captions are the original's picture's caption read, by stream index, as caption_windows() reads it, by
    the plan: the stream keeps its windows (captionWindows), span (captionSpan), gop (captionGop) and the file they
    were read of (captionSizeBytes, captionQh1), and the essence knows its captions where they tell them (closedCaptionsKnown). Without them, as the probe alone
    says them — only one that decoded a frame says the stream carries them — the record can't tell none from
    not seen.
    signature is the scan of the picture's packets for a caption signature, by stream index, as caption_scan() reads
    every one of them: where one carries it, the picture carries closed captions, known; only a complete one that
    found none, beside windows that show none, lets the record know it has none; one cut short that found none is not
    kept, and the record is as if none had been made. It reads the whole file, so a
    writer asks for it only when a deletion of the original is considered. What caption_signature() says alone
    is kept, and its false tells nothing."""
    if qh1 is None and not text(note):
        raise ValueError("a source record without the original's fixity needs a note that says why it has none")
    covers = [str(c) for c in covers or ()]
    if covers and (len(set(covers)) != len(covers) or not all(UUID_RE.match(c) for c in covers)):
        raise ValueError(f"a file covers episodes by their item ids, each once: {covers!r}")
    folder = os.path.dirname(library_path.replace("\\", "/"))
    file = {"name": library_original_name(name), "kind": "stream-container", "sizeBytes": size_bytes}
    if mtime:
        file["mtime"] = mtime
    if qh1:
        file["fixity"] = {"qh1": qh1}
    rec = {"schema": "zaentrum.library.source/2", "sourceId": source_id, "takenAt": taken_at, "takenBy": taken_by,
           "file": file}
    named = naming(name)
    if named:
        rec["naming"] = named
    rec["labels"] = labels(name, folder)
    raw = None
    if probe:
        facts = probed(probe, heads, captions, signature, file)
        raw = json_bytes(scrub_probe(probe, file["name"]))
        rec.update(container=facts["container"], offList=facts["offList"], fidelity=facts["fidelity"],
                   streams=facts["streams"],
                   sidecars=list(sidecars), covers=covers, essence=facts["essence"],
                   probe={"tool": "ffprobe", "version": probe_version, "at": taken_at,
                          "file": f"sources/{source_id}/ffprobe.json", "sha256": sha_bytes(raw), "note": text(note)})
    else:
        rec.update(container={"format": "", "durationMs": None, "bitrate": None, "title": None, "muxingApp": None,
                              "writingApp": None, "creationTime": None, "tags": {}},
                   fidelity={"class": "unknown", "fingerprint": None, "evidence": []}, streams=[],
                   sidecars=list(sidecars), covers=covers, essence={},
                   probe={"tool": "ffprobe", "version": None, "at": None, "file": None, "sha256": None,
                          "note": text(note) or "ffprobe was not available where this record was written; the "
                                                "original's streams, fidelity and essence are unknown"})
    return rec, raw


# ---------------------------------------------------------------- versions/<versionId>/version.json
def version_record(version_id, source, *, created_at, created_by, chapters=(), chapters_from=None, segments=(),
                   original_files=()):
    """versions/<versionId>/version.json for a version made from source, a source record: its edition as
    the name the file arrived under and its folder claimed — the source's labels say what they did —
    its presentation and runtime as the probe found them, the marks it keeps, and the source it was
    made from. original_files names the originals the version keeps in its folder: the source's
    file.name when the version is established with its original, which goes in beside the package, or
    taken in before anything packaged it; none for a re-package, whose original stays in the version
    that holds it."""
    streams = source.get("streams") or []
    v0 = next((x for x in streams if x["type"] == "video" and not x["dispositions"].get("attachedPic")), None)
    claims = source.get("labels") or {}
    folder_edition = claims.get("folderEdition")
    # what the name the file arrived under claimed, read when its source was recorded; a source record
    # from before 2026-10-08 still names the file as it arrived, and that name claims the same
    named = edition_word(claims.get("edition")) or edition_word(source["file"]["name"])
    kind = named or edition_word(folder_edition)
    evidence = [{"signal": "filename", "value": named, "weight": 0.6}] if named else \
        [{"signal": "folder-name", "value": text(folder_edition), "weight": 0.6}] if kind else []
    edition = {"kind": kind or "unknown", "label": text(folder_edition), "decidedBy": "inferred",
               "decidedAt": created_at, "evidence": evidence}
    dynamic = (v0.get("hdr") or {}).get("format") if v0 else None
    three_d = (v0 or {}).get("stereo3d")
    presentation = {
        "colour": "unknown",
        "dynamicRange": dynamic if dynamic in ("sdr", "hdr10", "hdr10plus", "hlg", "dolby-vision") else "unknown",
        "stereo3d": "none" if v0 is not None and not three_d else
                    {"side_by_side": "side-by-side", "sbs": "side-by-side", "top_and_bottom": "top-and-bottom",
                     "tb": "top-and-bottom", "mvc": "mvc"}.get(three_d or "", "unknown"),
        "aspectRatio": (v0 or {}).get("displayAspectRatio"),
    }
    marks = list(chapters)
    return {"schema": "zaentrum.library.version/2", "versionId": version_id, "createdAt": created_at,
            "createdBy": created_by, "edition": edition, "presentation": presentation,
            "runtimeMs": (source.get("container") or {}).get("durationMs"), "chapters": marks,
            "chaptersFrom": chapters_from if marks else None, "segments": list(segments),
            "sourceIds": [source["sourceId"]], "originalFiles": list(original_files)}


# ---------------------------------------------------------------- package.json
def rendition_end(v):
    """Where a rendition starts and its last segment ends, as the manifest measured it: startMs, a whole number of either sign, and
    durationMs, one from 0. One it gives none that is such a number of is left out."""
    return {**({"startMs": v["startMs"]} if gate_whole(v.get("startMs")) is not None else {}), **counts_of(v, ("durationMs",))}


def video_rendition(v):
    out = {"id": text(v.get("id")) or "v0", "dir": v.get("dir") or "hls/v0", "codec": v.get("codec") or "",
           "width": num(v.get("width")) or 0, "height": num(v.get("height")) or 0,
           "bitrateBps": num(v.get("bitrateBps")) or 0, "hdr": bool(v.get("hdr")),
           "frameRate": str(v.get("frameRate") or ""), "segments": num(v.get("segments")) or 0,
           "targetDuration": num(v.get("targetDuration")) or 0}
    if v.get("dynamicRange"):
        out["dynamicRange"] = v["dynamicRange"]
    if v.get("sourceStreamIndex") is not None:
        out["sourceStreamIndex"] = num(v["sourceStreamIndex"])
    if num(v.get("peakBitrateBps")) is not None and num(v["peakBitrateBps"]) >= 0:
        out["peakBitrateBps"] = num(v["peakBitrateBps"])
    out.update(rendition_end(v), **counts_of(v, ("pictures",)))
    ratio = v.get("sampleAspectRatio")
    if isinstance(ratio, str) and re.fullmatch(r"[1-9][0-9]{0,8}:[1-9][0-9]{0,8}", ratio):
        out["sampleAspectRatio"] = ratio
    if v.get("videoRange") in VIDEO_RANGES:
        out["videoRange"] = v["videoRange"]
    for key in ("label", "encoder"):
        if text(v.get(key)):
            out[key] = text(v[key])
    if v.get("hdr10Metadata") is True:
        out["hdr10Metadata"] = True
    if v.get("closedCaptions") is True:
        out["closedCaptions"] = True
    windows = caption_windows_of(v.get("captionWindows"))
    if windows is not None:
        out["captionWindows"] = windows
    offset = v.get("timestampOffset")
    if isinstance(offset, (int, float)) and not isinstance(offset, bool):
        out["timestampOffset"] = round(float(offset), 3)
    return out


def audio_rendition(a, i):
    title = text(a.get("title")) or ""
    purpose, purpose_from = audio_purpose({"disposition": {"comment": bool(a.get("commentary")),
                                                           "visual_impaired": bool(a.get("visualImpaired"))},
                                           "tags": {"title": title}})
    out = {"id": text(a.get("id")) or f"a{i}", "dir": a.get("dir") or f"hls/a{i}", "codec": a.get("codec") or "",
           "language": rendition_language(a.get("language")), "title": title, "default": bool(a.get("default")),
           "channels": num(a.get("channels")) or 0, "bitrateBps": num(a.get("bitrateBps")) or 0,
           "segments": num(a.get("segments")) or 0, "visible": bool(a.get("visible", True)),
           "purpose": purpose, "purposeFrom": purpose_from, "variant": title_variant(title)}
    for key in ("sourceStreamIndex", "sourceChannels"):
        if a.get(key) is not None:
            out[key] = num(a[key])
    out.update(rendition_end(a), **of_sources(a))
    if a.get("original") is not None:
        out["original"] = bool(a["original"])
    for key in ("group", "name"):
        if text(a.get(key)):
            out[key] = text(a[key])
    return out


def subtitle_rendition(s, i, from_sidecar=None):
    title = text(s.get("title")) or ""
    purpose, purpose_from = subtitle_purpose({"disposition": {"forced": bool(s.get("forced")),
                                                              "hearing_impaired": bool(s.get("hearingImpaired")),
                                                              "comment": bool(s.get("commentary"))},
                                              "tags": {"title": title}})
    out = {"id": text(s.get("id")) or f"sub{i}", "path": s.get("path") or f"subs/{i}.vtt",
           "language": rendition_language(s.get("language")), "title": title, "default": bool(s.get("default")),
           "forced": bool(s.get("forced")), "format": s.get("format") or "webvtt",
           "visible": bool(s.get("visible", True)), "purpose": purpose, "purposeFrom": purpose_from,
           "variant": title_variant(title)}
    if s.get("sourceStreamIndex") is not None:
        out["sourceStreamIndex"] = num(s["sourceStreamIndex"])
    if text(s.get("name")):
        out["name"] = text(s["name"])
    if text(s.get("hls")):
        out["hls"] = text(s["hls"])
    styled = styled_original(s.get("styled"))
    if styled:
        out["styled"] = styled
    if from_sidecar:
        out["fromSidecar"] = from_sidecar
    return {**out, **counts_of(s, ("cues", "emptyCues")), **of_sources(s)}


def styled_original(v):
    """A subtitle's styled original as its record keeps it, {path, format, cues, emptyCues}: the ASS/SSA script the
    package keeps beside the subtitle's own file (path), its text and styles as the stream or the file
    beside the original had them, in one of STYLED_FORMATS, and how many lines it has and how many of them show nothing, where the
    manifest counted them (cues, emptyCues). None for an entry that names none, no path,
    or a format a record does not know. Of a package of several originals, those whose stream it holds (of_sources)."""
    if not isinstance(v, dict) or not text(v.get("path")) or v.get("format") not in STYLED_FORMATS:
        return None
    return {"path": text(v["path"]), "format": v["format"], **counts_of(v, ("cues", "emptyCues")), **of_sources(v)}


def of_sources(entry):
    """{sourceIds} of a manifest's entry that says which originals' stream it holds, {} where it gives no list of ids: the
    deletion gate then takes it for none's of several."""
    ids = entry.get("sourceIds")
    ok = isinstance(ids, list) and ids and all(isinstance(i, str) and UUID_RE.match(i) for i in ids) and len(set(ids)) == len(ids)
    return {"sourceIds": list(ids)} if ok else {}


def font_file(f):
    """A font file of the package as its record keeps it: its path; the format its bytes are, one of
    FONT_FORMATS, or None for bytes that are none of them; the names a script asks for it by — its
    family, full and PostScript names, as its name table gives them — each once, in their order; and the
    stream of the original it was taken from (sourceStreamIndex), of several originals with which of them (of_sources).
    None for an entry without a path."""
    if not isinstance(f, dict) or not text(f.get("path")):
        return None
    out = {"path": text(f["path"]), "format": f.get("format") if f.get("format") in FONT_FORMATS else None,
           "names": list(dict.fromkeys(n for n in (text(x) for x in f.get("names") or []) if n))}
    if f.get("sourceStreamIndex") is not None:
        out["sourceStreamIndex"] = num(f["sourceStreamIndex"])
    return {**out, **of_sources(f)}


def trickplay(tp):
    if not tp:
        return None
    return {"vttPath": tp.get("vttPath") or "trickplay/thumbnails.vtt",
            "spritePattern": tp.get("spritePattern") or "trickplay/sprite-%04d.jpg",
            "intervalSec": num(tp.get("intervalSec")) or 10, "thumbWidth": num(tp.get("thumbWidth")) or 0,
            "thumbHeight": num(tp.get("thumbHeight")) or 0, "gridCols": num(tp.get("gridCols")) or 1,
            "gridRows": num(tp.get("gridRows")) or 1}


def hls_block(h):
    """The package's HLS layout as the packager wrote it: the master playlist, the segment length,
    the audio groups and the subtitle group, or None for a package that does not say."""
    if not isinstance(h, dict) or not text(h.get("master")) or not num(h.get("segmentSeconds")) \
            or num(h["segmentSeconds"]) < 1:
        return None
    return {"master": text(h["master"]), "segmentSeconds": num(h["segmentSeconds"]),
            "audioGroups": [g for g in (text(x) for x in h.get("audioGroups") or []) if g],
            "subtitleGroup": text(h.get("subtitleGroup"))}


def peak_bandwidth(folder, master="hls/master.m3u8"):
    """The highest BANDWIDTH the package's master playlist advertises, or None without one."""
    p = os.path.join(folder, master)
    if os.path.isfile(p):
        with open(p, encoding="utf-8", errors="replace") as f:
            peaks = [int(m) for m in re.findall(r"BANDWIDTH=(\d+)", f.read())]
        if peaks:
            return max(peaks)
    return None


def package_files(folder, dirs=PACKAGE_DIRS, jobs=1, outside=None):
    """Every file of the package in folder, as [(path relative to folder, hex sha256, size)]: the
    rendition, subtitle, trickplay and trailer folders, never the records beside them. With jobs
    above one that many files are read at a time: a package is thousands of small files, and on a
    share the wait for each, not the bytes, is what reading it costs. outside, when given, tells by
    its path a file in those folders that is no file of the package — attached_subtitle does — which
    is neither listed nor read."""
    found = []
    for sub in dirs:
        base = os.path.join(folder, sub)
        if not os.path.isdir(base):
            continue
        for rel in walk_files(base):
            found.append((os.path.join(sub, rel).replace(os.sep, "/"), os.path.join(base, rel)))
    if outside is not None:
        found = [entry for entry in found if not outside(entry[0])]

    def one(entry):
        rel, p = entry
        return rel, sha_file(p).split(":", 1)[1], os.path.getsize(p)

    if jobs > 1 and len(found) > 1:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=jobs) as pool:
            return sorted(pool.map(one, found))
    return sorted(one(entry) for entry in found)


def package_listing(folder, dirs=PACKAGE_DIRS):
    """Every file of the package in folder as package_files() lists it, with nothing read:
    [(path relative to folder, None, size)] — what a record with its checksums pending counts."""
    out = []
    for sub in dirs:
        base = os.path.join(folder, sub)
        if not os.path.isdir(base):
            continue
        for rel in walk_files(base):
            out.append((os.path.join(sub, rel).replace(os.sep, "/"), None, os.path.getsize(os.path.join(base, rel))))
    return sorted(out)


def record_entry(name, data):
    """A record about to be written, as checksums() lists it: (name, hex sha256, size)."""
    return name, hashlib.sha256(data).hexdigest(), len(data)


def checksums(listed, pending=False):
    """checksums.sha256 over listed — [(relative path, hex sha256, size)] — and the object a package
    record keeps of it: '<hex>  <path>' lines, sorted by path. Returns (bytes, object). With pending,
    nothing was hashed: no file is to be written (None), and the object says so in place of the
    file's hash, with the count and the bytes of what the file will list."""
    listed = sorted(listed, key=lambda e: e[0])
    files, total = len(listed), sum(size for _, _, size in listed)
    if pending:
        return None, {"file": SUMS, "algorithm": "sha256", "pending": True, "files": files, "bytes": total}
    data = "".join(f"{digest}  {rel}\n" for rel, digest, _ in listed).encode("utf-8")
    return data, {"file": SUMS, "algorithm": "sha256", "sha256": sha_bytes(data), "files": files, "bytes": total}


def complete(package_bytes):
    """The .complete marker, written last: sha256:<hex> of package.json and a line break."""
    return (sha_bytes(package_bytes) + "\n").encode("utf-8")


def package_record(package_id, manifest, listed, *, source=None, role="canonical", created_at=None,
                   packaged_by=None, duration_ms=None, peak_bandwidth_bps=None, sidecars=None, pending=False):
    """package.json for the package a packager manifest describes — the manifest the packager builds,
    or one a legacy package folder holds — and listed, every file the checksums written below it list
    ([(path, hex sha256, size)], the record they cover among them, the package files under hls/ subs/
    trickplay/ trailers/ the rest). Returns (record, notes). With pending, listed is the files as
    package_listing() counts them, none hashed, and the record says its checksums are pending.

    source is the record the package was made from — a source record, or an extra record that was
    probed — whose streams and essence say what the package failed to carry; without them that is said
    to be unmeasured. role is derived while the folder keeps the original beside the package, and
    canonical when it keeps none. sidecars maps a subtitle rendition's id to the copy of the subtitle
    file it was made from, as its source's sidecars[] names it (sources/<sourceId>/subtitle-<n>…),
    relative to the item folder. A subtitle is for what its manifest entry says, read as a source's
    stream is (subtitle_purpose): its forced flag, whether the stream it was made from is for the hard
    of hearing (hearingImpaired, as that stream's disposition said) or a commentary (commentary), then
    its title — so a stream sdh or a commentary by its disposition alone is so in both essences; an
    audio rendition likewise (audio_purpose): a commentary (commentary), for the visually impaired
    (visualImpaired), then its title. A video rendition whose init segment carries the original's
    HDR10 static metadata (hdr10Metadata) says so, and the package's essence has it when the source's
    has and every rendition in PQ, the top one among them, says so (package_essence). A video rendition
    whose own stream carries closed captions (closedCaptions) says so, and the package's essence has
    them when its top rendition says so (package_essence). A subtitle that
    keeps its styled original names it (styled_original), and the font files the manifest lists are the
    record's fonts (font_file), listed only when there are any — each only when it is one of the files
    listed, the package's own, or it is left out with a note; the package's essence has styled
    subtitles and fonts when it carries them for every stream of the source that has them
    (package_essence). What the manifest says the picture is as far as fields go (scan) is the record's
    scan (scan_block), and the essence has what was done of it, left out where it says nothing the
    record can read. The sources it says it was made of (sourceIds) are the record's. The playlist flags a reader could
    not follow are normalised, each with a note: a second default audio rendition is not one, a
    package with none has its first, a forced subtitle is never the default, and of the rest only
    the first default is one."""
    notes = []
    sidecars = sidecars or {}
    ren = manifest.get("renditions") or {}
    video = [video_rendition(v) for v in ren.get("video") or []]
    audio = [audio_rendition(a, i) for i, a in enumerate(ren.get("audio") or [])]
    surround = [audio_rendition(a, len(audio) + i) for i, a in enumerate(ren.get("audioSurround") or [])]
    subs = []
    for i, s in enumerate(manifest.get("subtitles") or []):
        sid = text(s.get("id")) or f"sub{i}"
        subs.append(subtitle_rendition(s, i, sidecars.get(sid)))
    # a styled original and a font file are files of the package, ones its checksums list: a path the
    # manifest names that is none of them is no file the package keeps, and no styling or font it carries
    own = {rel for rel, *_ in listed}
    for s in subs:
        if s.get("styled") and s["styled"]["path"] not in own:
            notes.append(f"subtitle {s['id']}'s styled original {s['styled']['path']} is no file of the package; "
                         f"left out")
            del s["styled"]
    fonts = []
    for x in (font_file(f) for f in manifest.get("fonts") or []):
        if x and x["path"] not in own:
            notes.append(f"font file {x['path']} is no file of the package; left out")
        elif x:
            fonts.append(x)
    defaults = [a for a in audio if a["default"]]
    for a in defaults[1:]:
        a["default"] = False
        notes.append(f"audio rendition {a['id']} was a second default in the package manifest; cleared")
    if audio and not defaults:
        audio[0]["default"] = True
        notes.append("no audio rendition was default in the package manifest; the first one is")
    for a in [a for a in surround if a["default"]][1:]:
        a["default"] = False
        notes.append(f"surround rendition {a['id']} was a second default in the package manifest; cleared")
    for s in subs:
        if s["default"] and (s["forced"] or s["purpose"] in ("forced", "signs-songs")):
            s["default"] = False
            notes.append(f"subtitle {s['id']} was a forced track flagged default; cleared")
    for s in [s for s in subs if s["default"] and not s["forced"]][1:]:
        s["default"] = False
        notes.append(f"subtitle {s['id']} was a second default; cleared")
    renditions = {"video": video, "audio": audio}
    if surround:
        renditions["audioSurround"] = surround
    streams = (source or {}).get("streams") or []
    scan = scan_block(manifest.get("scan"))
    pkg_essence = package_essence({"renditions": renditions, "subtitles": subs, "fonts": fonts, "scan": scan},
                                  (source or {}).get("essence"), streams)
    if streams:
        losses = losses_against(source.get("essence") or {}, pkg_essence, streams, renditions, subs)
    else:
        losses = [{"kind": "other", "detail": "the original was not probed, so what the package failed to "
                                              "carry was never measured", "sourceStreamIndex": None}]
    data, sums = checksums(listed, pending)
    doc = {"schema": "zaentrum.library.package/2", "packageId": package_id,
           "createdAt": ts(manifest.get("packagedAt")) or created_at,
           "packagedBy": text(manifest.get("packager")) or packaged_by or "unknown", "state": "complete",
           "role": role, "durationMs": num(manifest.get("durationMs")) or num(duration_ms) or 0,
           "renditions": renditions, "subtitles": subs}
    if "sourceIds" in manifest:
        ids = manifest["sourceIds"]
        if isinstance(ids, list) and ids and all(isinstance(i, str) and UUID_RE.match(i) for i in ids) and len(set(ids)) == len(ids):
            doc["sourceIds"] = list(ids)
        else:
            notes.append("sourceIds of the package manifest are no list of source ids; left out")
    if fonts:
        doc["fonts"] = fonts
    doc["trickplay"] = trickplay(manifest.get("trickplay"))
    hls = hls_block(manifest.get("hls"))
    if hls:
        doc["hls"] = hls
    if scan:
        doc["scan"] = scan
    doc.update(trailers=[],
               sizeBytes=sum(size for rel, _, size in listed if rel.split("/", 1)[0] in PACKAGE_DIRS),
               peakBandwidthBps=peak_bandwidth_bps,
               fidelity={"lossless": not losses, "losses": losses, "droppedSourceStreams": []},
               essence=pkg_essence, checksums=sums)
    return doc, notes


# ---------------------------------------------------------------- extras/<extraId>/extra.json
def extra_record(extra_id, *, created_at, created_by, kind, title, localized_titles=None, language=None,
                 season_number=None, origin=None, probe=None, probe_version=None, probed_at=None,
                 original_files=(), originals=(), packaged_from=(), heads=None, captions=None, signature=None):
    """extras/<extraId>/extra.json: what the extra is, as the catalog took it in, and what a probe of
    its original found. An extra of the platform keeps no original — it is deleted once the package is
    recorded — so original_files and originals stay empty, and packaged_from describes the original the
    package was made from: [{name, sizeBytes, fixity: {qh1}}], each named here as the library names an
    original, library_original_name() of the name it arrived under — the nth of several original-<n> —
    whatever name it is given. Without a language, the language spoken in its first audio track is the
    extra's. heads, captions and signature, as a source record's (source_record), are its attachments'
    first bytes, its picture's caption windows and whether its picture's packets carry a caption
    signature."""
    doc = {"schema": "zaentrum.library.extra/2", "extraId": extra_id, "createdAt": created_at,
           "createdBy": created_by, "kind": kind, "title": title, "localizedTitles": dict(localized_titles or {}),
           "language": language, "runtimeMs": None}
    if season_number is not None:
        doc["seasonNumber"] = season_number
    doc.update(originalFiles=list(original_files), originals=list(originals))
    if packaged_from:
        parts = len(packaged_from) > 1
        doc["packagedFrom"] = [dict(o, name=library_original_name(o.get("name"), i + 1 if parts else None))
                               for i, o in enumerate(packaged_from)]
    if origin:
        doc["origin"] = origin
    if probe:
        facts = probed(probe, heads, captions, signature)
        spoken = [x["language"] for x in facts["streams"] if x["type"] == "audio" and x.get("language")]
        doc.update(language=language or (spoken[0] if spoken else None), runtimeMs=facts["container"]["durationMs"],
                   **{k: v for k, v in facts.items() if k != "offList"}, probe={"tool": "ffprobe", "version": probe_version, "at": probed_at or created_at,
                                   "note": None})
    return doc


# ---------------------------------------------------------------- reading a chain back
def read_sums(path):
    """A sha256sum file as ({path: hex digest}, [lines that are not '<64 hex>  <path>'])."""
    entries, bad = {}, []
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.rstrip("\n")
            m = re.match(r"^([0-9a-f]{64})  (.+)$", line)
            if m:
                entries[m.group(2)] = m.group(1)
            elif line:
                bad.append(line)
    return entries, bad


def attached_subtitle(rel):
    """The hex sha256 an attached subtitle's name gives its bytes, when rel — a path in a version
    folder, relative to it — is the file of one (ATTACHED_SUBTITLE_RE); None for every other path."""
    m = ATTACHED_SUBTITLE_RE.match(rel.replace(os.sep, "/"))
    return m.group(1) if m else None


def chain_problems(folder, record="version.json", dirs=PACKAGE_DIRS, kept=(), full=False):
    """What is wrong with the chain of a version or an extra folder: .complete names package.json,
    package.json names checksums.sha256, which lists exactly the record, the originals kept beside it
    (kept) and every package file, of the count and total size package.json records, and the
    record's digest is the one listed. With full, every listed file is hashed too. An empty list is a
    chain that holds. A version's attached subtitle (attached_subtitle) is no file of its package:
    unless the checksums list it, the chain holds without it, and full holds its bytes to the hash its
    name gives them."""
    out = []
    version = record == "version.json"
    mark, pkg_path, sums_path = (os.path.join(folder, n) for n in (".complete", "package.json", SUMS))
    if not os.path.isfile(mark) or not os.path.isfile(pkg_path):
        return ["no package.json and .complete: the package never finished"]
    with open(mark, "rb") as f:
        head = f.read().decode("utf-8", "replace").strip()
    if head != sha_file(pkg_path):
        out.append(".complete does not name this package.json")
    try:
        with open(pkg_path, encoding="utf-8") as f:
            cs = (json.load(f) or {}).get("checksums") or {}
    except (OSError, ValueError) as e:
        return out + [f"package.json cannot be read: {e}"]
    if cs.get("pending") is True:
        # the chain is not closed yet: nothing was hashed, so there is no file to name, and what can
        # be held against the record is what it counted — the package's files, never an attached
        # subtitle, which nothing counted
        if os.path.isfile(sums_path):
            out.append(f"{SUMS} is here while package.json says its checksums are pending")
        found = [rel for rel, _, _ in _listing(folder, dirs)]
        attached = [rel for rel in found if version and attached_subtitle(rel)]
        present = [record] + [rel for rel in found if rel not in attached]
        if len(present) != cs.get("files"):
            out.append(f"the folder holds {len(present)} files, package.json counted {cs.get('files')}")
        total = sum(os.path.getsize(os.path.join(folder, rel)) for rel in present
                    if os.path.isfile(os.path.join(folder, rel)))
        if total != cs.get("bytes"):
            out.append(f"the folder's files total {total} bytes, package.json counted {cs.get('bytes')}")
        return out + (_attached_problems(folder, attached) if full else [])
    if not os.path.isfile(sums_path):
        return out + [f"{SUMS} is missing"]
    if sha_file(sums_path) != cs.get("sha256"):
        out.append(f"{SUMS} is not the one package.json names")
    listed, bad = read_sums(sums_path)
    out += [f"{SUMS} holds a line that is not one: {line[:80]!r}" for line in bad[:3]]
    found = {rel for rel, _, _ in _listing(folder, dirs)}
    attached = sorted(rel for rel in found if version and rel not in listed and attached_subtitle(rel))
    present = sorted({record} | {n for n in kept if os.path.isfile(os.path.join(folder, n))}
                     | (found - set(attached)))
    for rel in sorted(set(present) - set(listed)):
        out.append(f"{rel} is not listed in {SUMS}")
    for rel in sorted(set(listed) - set(present)):
        out.append(f"{SUMS} lists {rel}, which is not here")
    if len(listed) != cs.get("files"):
        out.append(f"{SUMS} lists {len(listed)} files, package.json says {cs.get('files')}")
    total = sum(os.path.getsize(os.path.join(folder, rel)) for rel in listed
                if os.path.isfile(os.path.join(folder, rel)))
    if total != cs.get("bytes"):
        out.append(f"the files {SUMS} lists total {total} bytes, package.json says {cs.get('bytes')}")
    rp = os.path.join(folder, record)
    if os.path.isfile(rp) and sha_file(rp).split(":", 1)[1] != listed.get(record):
        out.append(f"{record} does not match the digest {SUMS} lists for it")
    if full:
        for rel in sorted(set(listed) & set(present) - {record}):
            if sha_file(os.path.join(folder, rel)).split(":", 1)[1] != listed[rel]:
                out.append(f"{rel} does not match its checksum")
        out += _attached_problems(folder, attached)
    return out


def _attached_problems(folder, attached):
    """Each attached subtitle of attached, paths relative to folder, whose bytes are not the ones its
    name says."""
    out = []
    for rel in attached:
        digest = sha_file(os.path.join(folder, rel))
        if digest.split(":", 1)[1] != attached_subtitle(rel):
            out.append(f"{rel} is an attached subtitle whose bytes hash to {digest}, not to the one its name says")
    return out


def checksums_pending(folder):
    """True when the package.json in folder says its checksums are pending (package_record with
    pending): the chain .complete heads is to be closed by fill_checksums()."""
    try:
        with open(os.path.join(folder, "package.json"), encoding="utf-8") as f:
            return ((json.load(f) or {}).get("checksums") or {}).get("pending") is True
    except (OSError, ValueError):
        return False


def fill_checksums(folder, record="version.json", dirs=PACKAGE_DIRS, jobs=1):
    """Closes the chain of a version folder whose checksums are pending: every package file is
    hashed, with the record beside them, and what the folder is to hold is returned —
    (checksums.sha256 bytes, package.json bytes, .complete bytes) — to be written in that order, each
    in one step. The package record changes in its checksums alone. None when the folder's checksums
    are not pending, or when what it holds is no longer what the record counted: then nothing may be
    written, and chain_problems() says what is wrong. jobs is how many files are read at a time. An
    attached subtitle beside the package (attached_subtitle) is none of its files: it is neither read
    nor listed, and the chain closes as it would without it."""
    pkg_path = os.path.join(folder, "package.json")
    if not checksums_pending(folder) or chain_problems(folder, record, dirs):
        return None
    with open(pkg_path, encoding="utf-8") as f:
        package = json.load(f)
    with open(os.path.join(folder, record), "rb") as f:
        listed = package_files(folder, dirs, jobs, outside=attached_subtitle if record == "version.json" else None) \
            + [record_entry(record, f.read())]
    data, sums = checksums(listed)
    if (sums["files"], sums["bytes"]) != (package["checksums"].get("files"), package["checksums"].get("bytes")):
        return None  # a file changed between the count and the hash
    package["checksums"] = sums
    package_bytes = json_bytes(package)
    return data, package_bytes, complete(package_bytes)


def _listing(folder, dirs):
    """The package files under folder, by path, with nothing hashed."""
    out = []
    for sub in dirs:
        base = os.path.join(folder, sub)
        if os.path.isdir(base):
            out += [(os.path.join(sub, rel).replace(os.sep, "/"), None, None) for rel in walk_files(base)]
    return out

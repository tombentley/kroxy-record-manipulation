/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p><b>Audience and coverage.</b> This package is covered by the SPI-compatibility policy (part of
 * {@code manipulation.core.**}, minus the {@code core.internal} carve-out): from the freezing release,
 * evolution is additive-only.</p>
 *
 * <p>The payload-scope plugin contract for record manipulation: one record member in, one record member out, with a
 * presence-aware payload as the currency of the seam. A plugin implements
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService}; the framework
 * configures one {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform} per configured
 * step and applies it to every record member the step targets. A targeted member that is absent is not skipped:
 * the stage is invoked with {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.Null}.</p>
 *
 * <p><b>Presence is the payload's structure; shape is its data flow.</b> A {@code Payload} is exactly one of
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.Null} (the member is absent — a
 * tombstone, a keyless record, a null-valued header occurrence),
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.Empty} (the member exists but carries
 * no bytes),
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.Bytes} (bytes, nothing else),
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.SchemaTagged} (member bytes carrying a
 * resolved schema identity, pre-parse — the resolve-to-read boundary),
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.Tree} (a parsed tree, codec-tagged —
 * the read-to-write currency).
 * Cases are disjoint by construction. Validity is deliberately not a case: it stays in
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Result}, which a stage completes with.</p>
 *
 * <p><b>Terminology.</b> A <em>record member</em> is one of the record's key, its value, or one of its headers —
 * the unit a step is applied to. The word "field" is deliberately never used for a record member, because
 * payload formats have fields of their own. Inside a format, use the format's own vocabulary:
 * <em>schema field</em> (Avro, Protobuf), <em>property</em> (JSON).</p>
 *
 * <p>What a caller must know:</p>
 * <ul>
 *   <li><b>Lifecycle.</b> {@code configure} is called once, at startup, on the startup thread — throw any
 *       unchecked exception to fail startup instead of running misconfigured. The configured transform is then
 *       invoked once per targeted record member, in every case (see above). {@code close} is called at shutdown,
 *       after which the transform is never invoked again.</li>
 *   <li><b>Threading.</b> Transforms are invoked on the calling flow's assembly thread, sequentially with
 *       respect to the steps before and after them for the same record member. Steps for different records (and
 *       different members) may run concurrently, so transform instances must be thread-safe and must not carry
 *       per-member mutable state; per-member state belongs in locals. The returned stage may be completed on
 *       any thread; do not block on the calling thread — run slow work on your own executor and complete the
 *       stage when it finishes.</li>
 *   <li><b>Presence handling.</b> A stage always sees one of the {@code Payload} cases. A stage that does
 *       not opt in to presence handling passes the case through unchanged ({@code Null} in, {@code Null} out) and
 *       the record goes on byte- and header-identical. A stage that does handle presence case-splits:
 *       {@code Null} and {@code Empty} carry no data; the byte-carrying cases ({@code Bytes},
 *       {@code SchemaTagged}) carry the member's bytes; {@code Tree} carries a parsed tree. To make an absent
 *       member fail the record, prepend a gate step (e.g. {@code Chain[FailOnNull, …]}); to strip a null-valued
 *       header occurrence, {@code Chain[RemoveMemberOnNull, …]}; to synthesize a value, {@code Chain[SynthesizeIfNull, …]}.
 *       The gates are ordinary payload-scope plugins; ordering is the composition mechanism — there is no
 *       conditional configuration grammar.</li>
 *   <li><b>The result currency.</b> {@code apply} completes with a
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Result}, never with a bare payload:
 *       {@code Result.Value} (the member's post-step payload; reference-identical to the argument means "no
 *       change"), {@code Result.Problems} (a member that failed parse-and-check, as bounded data — mapped to a
 *       permanent, stage-attributed failure), or {@code Result.Clear} ("ensure the targeted member is absent" —
 *       not an error: not attributed, no metric label, short-circuits the rest of a {@code Chain}, and is mapped
 *       kind-aware by the bridging machinery — {@code clearKey()} / {@code clearValue()} for key and value,
 *       {@code removeAll(name)} — valued and null-valued occurrences — for a header target).
 *       {@code Problems} from the parse-and-check artifacts ({@link io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem})
 *       never carries a temporary failure signal. Problems are bounded and control-character-escaped at
 *       construction, and the list is capped at {@link io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions#MAX_PROBLEMS}.</li>
 *   <li><b>Parse and check.</b> A parse-and-check artifact is a
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadParser}: one object owning
 *       parse and schema check — validation <em>is</em> parsing — built by a format compiler, never wired
 *       per record. An artifact that can additionally check an already-materialised tree — what a read step
 *       produced, what a validator checks — implements
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadValidatingParser}, whose
 *       {@code validate(tree, options)} applies the same rules to the tree instead of bytes; a pipeline that
 *       parsed a member once carries the tree and never pays a second parse.
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions} carries
 *       only {@code maxProblems} (clamped {@code 1..MAX_PROBLEMS}) and namespaced {@code formatLimits};
 *       nothing else reaches the parse or the check. {@code ValidationProblem} components are truncated (64 / 256 / 512)
 *       and control-character-escaped (a backslash-u-hex sequence); that is escaping, not redaction —
 *       payload-derived content reaches logs and {@code recordErrors} bounded and escaped. Locators are
 *       opaque to the engine (RFC 6901 for JSON, {@code /} for Avro) and {@code code} is a token, never a
 *       metrics label.</li>
 *   <li><b>The zero-marshalling rule.</b> {@code context.read(p, codec)} reuses the tree {@code p} already
 *       carries iff the codec's tag has the same codec class (compared with {@code ==}) and schema key as the
 *       tag the tree was written with and the codec's tree type fits the tree; otherwise the payload is
 *       re-encoded once and parsed. The reuse is an optimisation, never a correctness assumption — fall back
 *       to re-encoding rather than guessing. {@code context.write(codec, tree)} never encodes: encoding
 *       happens at most once, the first
 *       time {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#bytes()} is called. A stage
 *       that returns its argument payload, reference-identical, changes nothing.</li>
 *   <li><b>Framing is stripped once, at the head; the identity rides the payload.</b> A pipeline that resolves a
 *       member does so in a single step that knows the framing; every step behind the head sees an unframed
 *       member. A resolved payload carries the identity its framing attested through
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#schemaId()} (a typed
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId} — the deprecated
 *       {@code schemaKey()} reports the carrying codec's tag verbatim), {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#rawSchemaType()}
 *       (the open dispatch token, e.g. {@code AVRO}) and
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#resolvedSchema()} (opaque to this
 *       contract; the built-ins carry a schema entry whose own {@code schemaId()} equals the payload's — the
 *       pair is carried and replaced as one unit). An out-of-band (header-carried) identity additionally rides a
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Framing}
 *       descriptor via {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#framing()}; in-band
 *       framing reports {@code null} there, because it re-emits through the payload's bytes. {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#unframedBytes()}
 *       hands the bytes a format parser should see (the member minus its prefix, or the member itself for
 *       out-of-band and unframed payloads); {@code bytes()} hands the member as it appears on the wire. An unedited payload carrying its original buffer serves it
 *       from {@code bytes()} verbatim; an edited one re-encodes once through its carried codec. Steps behind the head never
 *       look at the framing — they read the tree, or the unframed bytes, and let the boundary re-frame. {@code SchemaTagged}
 *       is the pre-parse form of the same carried identity; {@code Tree} the parsed one.</li>
 *   <li><b>Shading.</b> Codecs and SPI-visible modules must not be shaded, relocated or repackaged: the
 *       {@code CodecTag} identifies a codec by its {@code Class} object, and the class <em>is</em> the
 *       identity. A shaded duplicate is a different class — every tag check silently deopts to
 *       re-encode+parse. That is never corruption, but the zero-marshalling rule stops working for any
 *       pipeline whose steps load the shaded copy.</li>
 *   <li><b>Byte-oriented steps</b> (compression, HMAC, base64) call {@code member.bytes()}, do their work on
 *       the bytes, and return {@code Payload.ofBytes(...)} (zero remaining ⇒ {@code Empty}). They never trigger
 *       an encode they did not ask for, and a carried tree is encoded at most once for them.</li>
 *   <li><b>The record context.</b> A step nested in a managed pipeline sees where the record it is working on
 *       is and on whose behalf it is being processed: {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext#topic()},
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext#partition()},
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext#subject()} and
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext#headers()}. Headers are the
 *       headers as accumulated as of this step — the same view {@code StepInput.resolved()} presents at record scope —
 *       handed out as {@link io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView} records (the name
 *       never null; a null buffer value is a null-valued header, and the member arrives as
 *       {@code Payload.Null}). Out-of-band — tests, or
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext#simple()} — the accessors are
 *       absent: null, null, null and the empty list. Of these, only {@code subject()} references a type outside
 *       this project: {@code io.kroxylicious.identity.Subject}, the stable kroxylicious identity model, supplied
 *       by the proxy at run time. {@code headers()} references {@link io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView} —
 *       in-project, from the engine both contracts build on.</li>
 *   <li><b>Validity window.</b> The payload, its buffers, and every tree handed out by {@code read} are valid
 *       only until the enclosing record's processing completes: never retain them, never hand them to another
 *       thread, never mutate a wire-derived buffer's content. For wire-backed payloads, buffers share memory
 *       with the record block. The record context's headers share memory with the record block the same way.</li>
 *   <li><b>Trees have one owner at a time.</b> {@code read} may return the tree the payload carries rather than
 *       a copy, and reading takes ownership of it. A step that modifies the tree must return
 *       {@code context.write(codec, tree)}; the input payload is then <em>spent</em> — it must not be returned,
 *       read again, or passed on. Return the input payload only if the tree was not modified. To keep an input
 *       usable — try-or-keep, branching, a fallback when an edit may throw — snapshot it first with
 *       {@code Payload.ofBytes(member.bytes())}, or edit a copy. A tree passed to {@code context.write} is
 *       owned by the returned payload from that call on; do not mutate it afterwards.</li>
 *   <li><b>No format translation at the seam.</b> The contract does not map between payload formats. A codec
 *       handed bytes of an unexpected family fails with its own parse error; translation belongs in a plugin
 *       written for it.</li>
 * </ul>
 *
 * <p>What a caller must <em>not</em> assume:</p>
 * <ul>
 *   <li>When a step or a codec fails at run time, the exception type is a categorisation channel: throw
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException} or
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException} (or a subclass
 *       of either) to signal permanent vs temporary failure. The calling machinery preserves the
 *       categorisation; any other exception type is treated as permanent. A {@code Result.Problems} outcome is
 *       permanent by definition. The specific stack and attribution wrapping applied across the boundary — which
 *       wrapper carries which message, how deep the stack is — is unspecified beyond the categorisation. Never
 *       catch across the boundary and never rely on message text. At startup, any unchecked exception fails
 *       startup; the type is unspecified.</li>
 *   <li>{@code codec.tag()} must be equal across calls. The codec class is compared with {@code ==}
 *       (identity); the schema key with {@link java.util.Objects#equals}. Nothing else about tag values —
 *       stability of identity, interning, hash seeds — is defined. Schema keys must be value-semantic for
 *       the reuse rule to work, and it is the codec's responsibility to choose canonical ones.</li>
 *   <li>{@code context.read} may be observed by the calling framework (e.g. transcode counters). Observation
 *       never changes the behaviour, but it is not specified away either.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload} has no content equality; only
 *       reference identity is defined, and only as the "no change" signal.</li>
 *   <li>Unspecified behaviour is unspecified on purpose, and may change without notice.</li>
 * </ul>
 *
 * <p>Minimal shape of a step:</p>
 *
 * <pre>{@code
 * public final class Shout implements PayloadTransformService<Shout.Config> {
 *
 *     public record Config() { }
 *
 *     @Override
 *     public PayloadTransform configure(Config config, PayloadInitializationContext context) {
 *         return (member, ctx) -> {
 *             if (member instanceof Payload.Null || member instanceof Payload.Empty) {
 *                 return CompletableFuture.completedFuture(Result.value(member)); // presence passthrough
 *             }
 *             ByteBuffer in = member.bytes();
 *             byte[] bytes = new byte[in.remaining()];
 *             in.get(bytes);
 *             for (int i = 0; i < bytes.length; i++) {
 *                 if (bytes[i] >= 'a' && bytes[i] <= 'z') {
 *                     bytes[i] -= 32; // ASCII lowercase to upper
 *                 }
 *             }
 *             return CompletableFuture.completedFuture(Result.value(Payload.ofBytes(ByteBuffer.wrap(bytes))));
 *         };
 *     }
 * }
 * }</pre>
 *
 * <p>A codec-using step instead reads its member with {@code context.read(member, CODEC)}, edits the returned
 * tree in place, and returns {@code context.write(CODEC, tree)} when it changed anything, or {@code member}
 * when it did not — wrapped in {@code Result.value(...)} either way. It case-splits on {@code Payload.Null}
 * first: a codec handed a {@code Null} member fails with {@code IllegalStateException}.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core.payload;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;

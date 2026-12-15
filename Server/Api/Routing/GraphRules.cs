// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections.Frozen;
using Gaeco.EventRouter.Api.Data;
using Gaeco.Access.Contracts;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.Ontology.Projection.Entities;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>
/// What a use case may do with a classification: the properties it may read and those it may write,
/// over all its user groups. Write includes read. A use case without rights on a classification has
/// none (null from <see cref="IGraphRules.RightsOf"/>).
/// </summary>
public sealed record UseCaseRights(IReadOnlySet<string> Read, IReadOnlySet<string> Write)
{
    /// <summary>Some property may be written: the use case may change nodes of the classification.</summary>
    public bool CanWrite => Write.Count > 0;
}

/// <summary>A use case that may read a classification, with the properties it may read.</summary>
public sealed record Reader(Guid UseCase, IReadOnlySet<string> Properties);

/// <summary>
/// What changes are checked against and who sees them: the projections of the use cases, guidelines,
/// ontologies and access rights.
/// </summary>
public interface IGraphRules
{
    bool UseCaseExists(Guid useCaseId);

    /// <summary>Whether a guideline defines the classification.</summary>
    bool IsDefined(string classification);

    /// <summary>
    /// The identifiers of the properties the guidelines assign the classification: the keys its values
    /// are stored under.
    /// </summary>
    IReadOnlySet<string> PropertiesOf(string classification);

    /// <summary>The rights of an existing use case on the classification; null without any.</summary>
    UseCaseRights? RightsOf(Guid useCaseId, string classification);

    /// <summary>The existing use cases that may read the classification, ordered by id.</summary>
    IReadOnlyList<Reader> ReadersOf(string classification);

    /// <summary>
    /// Why the ontologies do not allow a relation between nodes of these classifications
    /// (<see cref="OntologyRelations.Refusal"/>); null when they do.
    /// </summary>
    string? RelationRefusal(string subject, string predicate, string @object);
}

/// <summary>
/// The read positions of the Guideline, the Access and the Ontology projection: each batch a projection
/// applies moves its checkpoint in the same transaction, so what it holds changes only when its
/// checkpoint changes. A rebuild reads the topic again from its start under a new generation and can end
/// at an offset saved before, under the same topic id; the generation tells the two apart.
/// </summary>
public sealed record RulesVersion(string Guidelines, string Access, string Ontologies)
{
    /// <summary>The position of the Guideline projection, as an SQL expression.</summary>
    public static readonly string GuidelinesSql = Of("guideline_checkpoint");

    /// <summary>The position of the Access projection, as an SQL expression.</summary>
    public static readonly string AccessSql = Of("access_checkpoint");

    /// <summary>The position of the Ontology projection, as an SQL expression.</summary>
    public static readonly string OntologiesSql = Of("ontology_checkpoint");

    /// <summary>One projection's position, as text, from its checkpoint table.</summary>
    private static string Of(string checkpoints) => $"""
        (SELECT md5(coalesce(string_agg(concat_ws(':', topic, "partition", topic_id, generation, rebuilding, next_offset),
            '|' ORDER BY topic, "partition"), '')) FROM {checkpoints})
        """;
}

/// <summary>Reads the rules that validating changes about these use cases and classifications looks up.</summary>
public interface IRulePreparer
{
    /// <summary>
    /// The positions of the projections the rules were last read at; null when they do not come from
    /// the projections.
    /// </summary>
    RulesVersion? Version { get; }

    /// <remarks>
    /// The rights of every use case on the classifications are read, for whom a change goes to, and the
    /// relations the ontologies allow.
    /// </remarks>
    Task PrepareAsync(IReadOnlyCollection<Guid> useCases, IReadOnlyCollection<string> classifications, CancellationToken cancellationToken);

    /// <summary>
    /// Reads only the use cases and the rights of every use case on the classifications: who may read
    /// what, for publishing.
    /// </summary>
    Task PrepareRightsAsync(IReadOnlyCollection<string> classifications, CancellationToken cancellationToken);

    /// <summary>Forgets the rights read so far; the next step reads what it needs again.</summary>
    void Forget();

    /// <summary>
    /// Whether the rules can be read now: every projection has caught up (the catch-up rule) and none
    /// is rebuilding. Otherwise <paramref name="waitingFor"/> says what the router waits for.
    /// </summary>
    bool IsReady(out string waitingFor);

    /// <summary>
    /// Whether the Access projection has caught up at <paramref name="rightsPosition"/>, the position
    /// saved with its data in the rights topic: then what it saved there are whole transactions of the
    /// AccessService (the catch-up rule).
    /// </summary>
    bool AccessCaughtUpAt(long rightsPosition);
}

/// <summary>
/// The rules, read from the projections ahead of a block of changes and kept while the projection
/// they come from stays at its position (<see cref="RulesVersion"/>). Validating and fanning out then
/// need no database round trip.
/// </summary>
/// <remarks>
/// The use cases are read for every block, so a deleted use case is gone from the next block on. The
/// guidelines are read per classification a block needs. The access rights are read per
/// classification, for every use case at once, and only for the classifications a step needs: a use
/// case may hold hundreds of thousands of property rights. The routing loop forgets them after each
/// step (<see cref="Forget"/>). The relations the ontologies allow are read as a whole when a block is
/// checked and the Ontology projection moved since (<see cref="OntologyRelations"/>), and kept.
/// </remarks>
public sealed class ProjectionRules(
    IServiceScopeFactory scopes,
    IUseCaseProjectionProgress useCaseProgress,
    IGuidelineProjectionProgress guidelineProgress,
    IAccessProjectionProgress accessProgress,
    IOntologyProjectionProgress ontologyProgress) : IGraphRules, IRulePreparer
{
    /// <summary>The classifications whose rights one query reads.</summary>
    private const int RightsChunk = 100;

    private readonly Dictionary<string, bool> _defined = new(StringComparer.Ordinal);
    private readonly Dictionary<string, IReadOnlySet<string>> _properties = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ClassificationRights> _rights = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _propertyPool = new(StringComparer.Ordinal);
    private HashSet<Guid> _useCases = [];
    private OntologyRelations? _ontologies;

    public RulesVersion? Version { get; private set; }

    public bool IsReady(out string waitingFor)
    {
        var behind = new List<string>();
        var useCases = useCaseProgress.Current;
        var guidelines = guidelineProgress.Current;
        var access = accessProgress.Current;
        var ontologies = ontologyProgress.Current;
        Check("use cases", useCases.CaughtUp, useCases.Rebuilding, useCases.Pending);
        Check("guidelines", guidelines.CaughtUp, guidelines.Rebuilding, guidelines.Pending);
        Check("ontologies", ontologies.CaughtUp, ontologies.Rebuilding, ontologies.Pending);
        Check("access rights", access.CaughtUp, access.Rebuilding, access.Pending);

        waitingFor = behind.Count == 0 ? string.Empty : "Waiting for the rules: " + string.Join(", ", behind);
        return behind.Count == 0;

        void Check(string name, bool caughtUp, bool rebuilding, long pending)
        {
            if (rebuilding)
                behind.Add($"{name} (rebuilding)");
            else if (!caughtUp)
                behind.Add($"{name} ({pending} pending)");
        }
    }

    // The position covers rights saved between reading the progress and reading the database.
    public bool AccessCaughtUpAt(long rightsPosition) =>
        accessProgress.Current is { CaughtUp: true, Rebuilding: false } access
        && access.Topics.TryGetValue(AccessTopics.ClassificationRights, out var rights) && rights.Position == rightsPosition;

    public bool UseCaseExists(Guid useCaseId) => _useCases.Contains(useCaseId);
    public bool IsDefined(string classification) => _defined.GetValueOrDefault(classification);
    public IReadOnlySet<string> PropertiesOf(string classification) =>
        _properties.GetValueOrDefault(classification) ?? new HashSet<string>();

    public UseCaseRights? RightsOf(Guid useCaseId, string classification) =>
        _useCases.Contains(useCaseId) && _rights.TryGetValue(classification, out var rights)
            ? rights.ByUseCase.GetValueOrDefault(useCaseId)
            : null;

    public IReadOnlyList<Reader> ReadersOf(string classification)
    {
        if (!_rights.TryGetValue(classification, out var rights))
            return [];
        // A use case the UseCase projection does not know (deleted, or not arrived yet) reads nothing.
        return rights.Readers ??= rights.ByUseCase
            .Where(r => _useCases.Contains(r.Key))
            .OrderBy(r => r.Key)
            .Select(r => new Reader(r.Key, r.Value.Read))
            .ToList();
    }

    public string? RelationRefusal(string subject, string predicate, string @object) =>
        (_ontologies ?? OntologyRelations.Empty).Refusal(subject, predicate, @object);

    public void Forget() => _rights.Clear();

    public Task PrepareAsync(
        IReadOnlyCollection<Guid> useCases, IReadOnlyCollection<string> classifications, CancellationToken cancellationToken) =>
        PrepareAsync(classifications, guidelines: true, cancellationToken);

    public Task PrepareRightsAsync(IReadOnlyCollection<string> classifications, CancellationToken cancellationToken) =>
        PrepareAsync(classifications, guidelines: false, cancellationToken);

    private async Task PrepareAsync(IReadOnlyCollection<string> classifications, bool guidelines, CancellationToken cancellationToken)
    {
        using var scope = scopes.CreateScope();
        var services = scope.ServiceProvider;
        // The positions first: what is read after them is at least as new.
        Invalidate(await ReadVersionAsync(services.GetRequiredService<RouterDbContext>(), cancellationToken));

        // Read every time: the projection's applied count is no version (it starts again from 0 with
        // each batch), so a deletion can leave it as it was.
        var catalog = services.GetRequiredService<IUseCaseCatalog>();
        var useCases = (await catalog.GetUseCasesAsync(cancellationToken))
            .Select(u => u.UseCaseId)
            .ToHashSet();
        if (!useCases.SetEquals(_useCases))
        {
            _useCases = useCases;
            foreach (var rights in _rights.Values)
                rights.Readers = null;
        }
        if (guidelines && _ontologies is null)
            _ontologies = await ReadOntologiesAsync(services.GetRequiredService<IOntologyQueries>(), cancellationToken);
        if (classifications.All(c => (!guidelines || _defined.ContainsKey(c)) && _rights.ContainsKey(c)))
            return;

        var guidelineCatalog = services.GetRequiredService<IGuidelineCatalog>();
        foreach (var classification in classifications.Where(c => guidelines && !_defined.ContainsKey(c)).Distinct().ToList())
        {
            _defined[classification] = await guidelineCatalog.IsClassificationDefinedAsync(classification, cancellationToken);
            _properties[classification] = (await guidelineCatalog.GetPropertiesAsync(classification, cancellationToken))
                // A value is keyed by the assigned property, which several classification properties
                // can share under identifiers of their own.
                .Select(property => property.Property?.Identifier ?? property.Identifier)
                .OfType<string>()
                // Classifications of one guideline share most of their properties.
                .Select(PoolProperty)
                .ToFrozenSet(StringComparer.Ordinal);
        }

        var missing = classifications.Where(c => !_rights.ContainsKey(c)).Distinct(StringComparer.Ordinal).ToList();
        if (missing.Count == 0)
            return;
        var access = services.GetRequiredService<IAccessCatalog>();
        // Property identifiers repeat across classifications and use cases.
        var pool = new Dictionary<string, string>(StringComparer.Ordinal);
        string Pool(string text)
        {
            if (pool.TryGetValue(text, out var pooled))
                return pooled;
            pool[text] = text;
            return text;
        }
        foreach (var chunk in missing.Chunk(RightsChunk))
        {
            var read = chunk.ToDictionary(c => c, _ => new Dictionary<Guid, (HashSet<string> Read, HashSet<string> Write)>(),
                StringComparer.Ordinal);
            await foreach (var row in access.StreamRightsAsync(classificationIdentifiers: chunk, cancellationToken: cancellationToken))
            {
                var byUseCase = read[row.ClassificationIdentifier];
                var useCase = row.UseCaseId;
                if (!byUseCase.TryGetValue(useCase, out var sets))
                    byUseCase[useCase] = sets = (new HashSet<string>(StringComparer.Ordinal), new HashSet<string>(StringComparer.Ordinal));
                foreach (var right in row.Properties)
                {
                    // A right this contract version does not know grants nothing.
                    var write = right.Right == AccessRights.Write;
                    if (!write && right.Right != AccessRights.Read)
                        continue;
                    var property = Pool(right.PropertyIdentifier);
                    sets.Read.Add(property);
                    if (write)
                        sets.Write.Add(property);
                }
            }
            foreach (var (classification, byUseCase) in read)
            {
                _rights[classification] = new ClassificationRights(byUseCase.ToDictionary(
                    r => r.Key,
                    r => new UseCaseRights(r.Value.Read.ToFrozenSet(StringComparer.Ordinal), r.Value.Write.ToFrozenSet(StringComparer.Ordinal))));
            }
        }
    }

    private string PoolProperty(string identifier)
    {
        if (_propertyPool.TryGetValue(identifier, out var pooled))
            return pooled;
        _propertyPool[identifier] = identifier;
        return identifier;
    }

    /// <summary>The object properties with their domain and range, and the class hierarchy, in three queries.</summary>
    private static async Task<OntologyRelations> ReadOntologiesAsync(IOntologyQueries ontologies, CancellationToken cancellationToken)
    {
        var properties = await ontologies.Predicates.Select(p => p.Uri).Distinct().ToListAsync(cancellationToken);
        var classes = await ontologies.RelationClasses
            .Select(r => new { r.PropertyUri, Subject = r.Role == OntologyRelationRole.Subject, r.ClassUri })
            .Distinct()
            .ToListAsync(cancellationToken);
        var edges = await ontologies.SubClassOf.Select(e => new { e.ClassUri, e.ParentUri }).Distinct().ToListAsync(cancellationToken);
        return new OntologyRelations(
            properties,
            classes.Select(c => (c.PropertyUri, c.Subject, c.ClassUri)),
            edges.Select(e => (e.ClassUri, e.ParentUri)));
    }

    private static async Task<RulesVersion> ReadVersionAsync(RouterDbContext db, CancellationToken cancellationToken)
    {
        await db.Database.OpenConnectionAsync(cancellationToken);
        await using var command = db.Database.GetDbConnection().CreateCommand();
        command.CommandText = $"SELECT {RulesVersion.GuidelinesSql}, {RulesVersion.AccessSql}, {RulesVersion.OntologiesSql}";
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new RulesVersion(reader.GetString(0), reader.GetString(1), reader.GetString(2));
    }

    /// <summary>Drops what was read of a projection that moved since.</summary>
    private void Invalidate(RulesVersion now)
    {
        if (now.Guidelines != Version?.Guidelines)
        {
            _defined.Clear();
            _properties.Clear();
            _propertyPool.Clear();
        }
        if (now.Access != Version?.Access)
            _rights.Clear();
        if (now.Ontologies != Version?.Ontologies)
            _ontologies = null;
        Version = now;
    }

    /// <summary>The rights of every use case on one classification; its readers once listed.</summary>
    private sealed class ClassificationRights(Dictionary<Guid, UseCaseRights> byUseCase)
    {
        public Dictionary<Guid, UseCaseRights> ByUseCase { get; } = byUseCase;
        public List<Reader>? Readers { get; set; }
    }
}

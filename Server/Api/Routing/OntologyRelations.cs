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

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>
/// The relations the ontologies allow, all ontologies together: each object property with its domain and
/// range, and the direct superclasses of every class. A relation (subject, predicate, object) is allowed
/// when the predicate is an object property, the subject's classification is in its domain or a subclass
/// of a class there, and the object's classification likewise in its range.
/// </summary>
/// <remarks>
/// <para>
/// A predicate several ontologies declare allows the union of their domains and ranges. A side no ontology
/// restricts allows every class: an object property without <c>rdfs:domain</c> or <c>rdfs:range</c>, or
/// only a class expression such as <c>owl:unionOf</c> there, which the ontology contract leaves out;
/// likewise <c>owl:Thing</c> or <c>rdfs:Resource</c> as domain or range.
/// </para>
/// <para>
/// Holds no labels and no classes without relations or superclasses. The superclasses a check walks are
/// kept per classification, only those in some domain or range. Used by the routing loop alone.
/// </para>
/// </remarks>
public sealed class OntologyRelations
{
    /// <summary>The most classes a reason lists of a domain or range.</summary>
    private const int ListedClasses = 5;

    private static readonly FrozenSet<string> Everything =
        FrozenSet.Create(StringComparer.Ordinal, "http://www.w3.org/2002/07/owl#Thing", "http://www.w3.org/2000/01/rdf-schema#Resource");

    /// <summary>No ontology: no predicate is an object property.</summary>
    public static readonly OntologyRelations Empty = new([], [], []);

    /// <summary>Per object property its domain and range; null for a side that allows every class.</summary>
    private readonly Dictionary<string, (FrozenSet<string>? Domain, FrozenSet<string>? Range)> _properties;

    private readonly Dictionary<string, string[]> _parents;

    /// <summary>The classes of every domain and range: the only superclasses a check looks for.</summary>
    private readonly HashSet<string> _related;

    /// <summary>Per classification checked, its superclasses in <see cref="_related"/>.</summary>
    private readonly Dictionary<string, string[]> _relatedAncestors = new(StringComparer.Ordinal);

    /// <param name="properties">The object properties.</param>
    /// <param name="relationClasses">The domain (<c>Subject: true</c>) and range classes of the object properties.</param>
    /// <param name="subClassOf">The direct superclass edges.</param>
    public OntologyRelations(
        IEnumerable<string> properties,
        IEnumerable<(string Property, bool Subject, string Class)> relationClasses,
        IEnumerable<(string Class, string Parent)> subClassOf)
    {
        var pool = new Dictionary<string, string>(StringComparer.Ordinal);
        string Pool(string text)
        {
            if (pool.TryGetValue(text, out var pooled))
                return pooled;
            pool[text] = text;
            return text;
        }

        var sides = new Dictionary<string, (HashSet<string> Domain, HashSet<string> Range)>(StringComparer.Ordinal);
        foreach (var property in properties)
            sides.TryAdd(Pool(property), (new HashSet<string>(StringComparer.Ordinal), new HashSet<string>(StringComparer.Ordinal)));
        _related = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (property, subject, @class) in relationClasses)
        {
            // The contract lists every predicate of a relation; a row without one is left out.
            if (!sides.TryGetValue(property, out var side))
                continue;
            var pooled = Pool(@class);
            (subject ? side.Domain : side.Range).Add(pooled);
            _related.Add(pooled);
        }
        _properties = sides.ToDictionary(
            s => s.Key,
            s => (Restriction(s.Value.Domain), Restriction(s.Value.Range)),
            StringComparer.Ordinal);

        _parents = subClassOf
            .GroupBy(e => Pool(e.Class), StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.Select(e => Pool(e.Parent)).Distinct(StringComparer.Ordinal).ToArray(), StringComparer.Ordinal);
    }

    /// <summary>
    /// Why the ontologies do not allow the relation; null when they do. Names the classes and the allowed
    /// domain or range, never the nodes, so equal violations read the same.
    /// </summary>
    /// <param name="subject">The classification of the subject.</param>
    /// <param name="predicate">The predicate.</param>
    /// <param name="object">The classification of the object.</param>
    public string? Refusal(string subject, string predicate, string @object)
    {
        if (!_properties.TryGetValue(predicate, out var property))
            return $"{predicate} is no object property of any ontology.";
        var reasons = new List<string>(2);
        if (property.Domain is { } domain && !IsA(subject, domain))
            reasons.Add($"The subject of {predicate} must be {Allowed(domain)}, not a {subject}.");
        if (property.Range is { } range && !IsA(@object, range))
            reasons.Add($"The object of {predicate} must be {Allowed(range)}, not a {@object}.");
        return reasons.Count == 0 ? null : string.Join(" ", reasons);
    }

    private static FrozenSet<string>? Restriction(HashSet<string> classes) =>
        classes.Count == 0 || classes.Overlaps(Everything) ? null : classes.ToFrozenSet(StringComparer.Ordinal);

    /// <summary>The class is one of the classes or a subclass of one of them.</summary>
    private bool IsA(string @class, FrozenSet<string> classes)
    {
        if (classes.Contains(@class))
            return true;
        foreach (var ancestor in RelatedAncestors(@class))
        {
            if (classes.Contains(ancestor))
                return true;
        }
        return false;
    }

    /// <summary>The transitive superclasses of a class that are in some domain or range; a cycle ends the walk.</summary>
    private string[] RelatedAncestors(string @class)
    {
        if (_relatedAncestors.TryGetValue(@class, out var known))
            return known;
        var seen = new HashSet<string>(StringComparer.Ordinal) { @class };
        var queue = new Queue<string>();
        queue.Enqueue(@class);
        var related = new List<string>();
        while (queue.TryDequeue(out var next))
        {
            if (!_parents.TryGetValue(next, out var parents))
                continue;
            foreach (var parent in parents)
            {
                if (!seen.Add(parent))
                    continue;
                if (_related.Contains(parent))
                    related.Add(parent);
                queue.Enqueue(parent);
            }
        }
        return _relatedAncestors[@class] = [.. related];
    }

    /// <summary>A domain or range as a reason names it, with at most <see cref="ListedClasses"/> classes.</summary>
    private static string Allowed(FrozenSet<string> classes)
    {
        if (classes.Count == 1)
            return $"a {classes.First()} or a subclass of it";
        var ordered = classes.Order(StringComparer.Ordinal).ToList();
        var listed = string.Join(", ", ordered.Take(ListedClasses));
        var more = ordered.Count > ListedClasses ? $" (or {ordered.Count - ListedClasses} more)" : string.Empty;
        return $"one of {listed}{more} or a subclass of one";
    }
}

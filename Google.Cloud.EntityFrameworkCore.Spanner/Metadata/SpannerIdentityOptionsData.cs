// Copyright 2025, Google Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System;
using System.Text;
using JetBrains.Annotations;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace Google.Cloud.EntityFrameworkCore.Spanner.Metadata;

public class SpannerIdentityOptionsData : IEquatable<SpannerIdentityOptionsData>
{
    public static readonly SpannerIdentityOptionsData Default = new ();

    private string _sequenceKind = "BIT_REVERSED_POSITIVE";

    public virtual GenerationStrategy GenerationStrategy { get; set; } = GenerationStrategy.GeneratedByDefault;

    [CanBeNull]
    public virtual string SequenceKind
    {
        get => _sequenceKind;
        set
        {
            if (value is not null)
            {
                ValidateSequenceKind(value);
            }
            _sequenceKind = value;
        }
    }

    internal static void ValidateSequenceKind(string sequenceKind)
    {
        if (!IsValidSequenceKind(sequenceKind))
        {
            throw new ArgumentException(
                $"Invalid sequence kind '{sequenceKind}'. SequenceKind must be a valid unquoted Cloud Spanner identifier containing only ASCII letters, digits, and underscores, and cannot start with a digit.",
                nameof(sequenceKind));
        }
    }

    private static bool IsValidSequenceKind(string sequenceKind)
    {
        if (string.IsNullOrEmpty(sequenceKind))
        {
            return false;
        }

        if (!char.IsAsciiLetter(sequenceKind[0]) && sequenceKind[0] != '_')
        {
            return false;
        }

        for (var index = 1; index < sequenceKind.Length; index++)
        {
            var character = sequenceKind[index];
            if (!char.IsAsciiLetterOrDigit(character) && character != '_')
            {
                return false;
            }
        }

        return true;
    }

    public virtual string Serialize()
    {
        var builder = new StringBuilder();

        EscapeAndQuote(builder, GenerationStrategy);
        builder.Append(", ");
        EscapeAndQuote(builder, SequenceKind);

        return builder.ToString();
    }

    public static SpannerIdentityOptionsData Get(IReadOnlyAnnotatable annotatable)
        => Deserialize((string)annotatable[SpannerAnnotationNames.Identity]);

    public static SpannerIdentityOptionsData Deserialize(string value)
    {
        var data = new SpannerIdentityOptionsData();
        if (value is null)
        {
            return data;
        }
        try
        {
            var position = 0;
            SkipWhitespace(value, ref position);
            data.GenerationStrategy = AsGenerationStrategy(ExtractValue(value, ref position)) ?? Default.GenerationStrategy;
            ConsumeCommaSeparator(value, ref position);
            data.SequenceKind = ExtractValue(value, ref position) ?? Default.SequenceKind;
            SkipWhitespace(value, ref position);
            if (position != value.Length)
            {
                throw new FormatException($"Unexpected trailing content at position {position}.");
            }
            return data;
        }
        catch (Exception ex)
        {
            throw new ArgumentException($"Couldn't deserialize {nameof(SpannerIdentityOptionsData)} from annotation", ex);
        }
    }

    private static void EscapeAndQuote(StringBuilder builder, object value)
    {
        builder.Append("'");
        if (value is not null)
        {
            builder.Append(value.ToString()!.Replace("'", "''"));
        }
        builder.Append("'");
    }

    private static void SkipWhitespace(string value, ref int position)
    {
        while (position < value.Length && char.IsWhiteSpace(value[position]))
        {
            position++;
        }
    }

    private static void ConsumeCommaSeparator(string value, ref int position)
    {
        SkipWhitespace(value, ref position);
        if (position >= value.Length || value[position] != ',')
        {
            throw new FormatException($"Expected ',' separator at position {position}.");
        }
        position++;
        SkipWhitespace(value, ref position);
    }

    private static string ExtractValue(string value, ref int position)
    {
        if (position >= value.Length || value[position] != '\'')
        {
            throw new FormatException($"Expected opening quote at position {position}.");
        }

        var start = position;
        var contentStart = start + 1;
        var index = contentStart;
        var length = value.Length;
        var hasEscapedQuotes = false;

        while (index < length)
        {
            var quoteIndex = value.IndexOf('\'', index);
            if (quoteIndex == -1)
            {
                break;
            }

            // Annotation serialization (EscapeAndQuote) doubles single quotes ('') per EF Core
            // conventions rather than using GoogleSQL backslash escaping.
            // Meaning: Double single quotes ('') is never sent to Spanner. It is only
            // serialized as part of the migrations definition, e.g.
            // Id = table.Column<long>(nullable: false).Annotation("Spanner:Identity", "'GeneratedByDefault', 'BIT_REVERSED_POSITIVE'"),
            // Note that no valid Spanner annotation or identity value contains any
            // single quotes, so in real life, it will never contain any double single quotes.
            if (quoteIndex + 1 < length && value[quoteIndex + 1] == '\'')
            {
                hasEscapedQuotes = true;
                index = quoteIndex + 2;
                continue;
            }

            position = quoteIndex + 1;
            if (quoteIndex == contentStart)
            {
                return null;
            }

            var extracted = value.Substring(contentStart, quoteIndex - contentStart);
            return hasEscapedQuotes ? extracted.Replace("''", "'") : extracted;
        }

        throw new FormatException($"Unterminated quote starting at position {start}.");
    }

    private static GenerationStrategy? AsGenerationStrategy(string value)
    {
        if (value == null)
        {
            return null;
        }
        if (Enum.TryParse<GenerationStrategy>(value, out var generationStrategy)
            && Enum.IsDefined(generationStrategy))
        {
            return generationStrategy;
        }
        return null;
    }

    public override bool Equals(object obj)
        => obj is SpannerIdentityOptionsData other && Equals(other);

    public override int GetHashCode() => HashCode.Combine(GenerationStrategy, SequenceKind);

    public virtual bool Equals(SpannerIdentityOptionsData other)
        => other is not null
           && (
               ReferenceEquals(this, other)
               || GenerationStrategy == other.GenerationStrategy
               && Equals(SequenceKind, other.SequenceKind)
           );
}
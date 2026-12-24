#!/usr/bin/env bash
set -euo pipefail

solution=Mule.sln
config=Release
version_args=()
version="${INTERNAL_VERSION:-${PUBLIC_VERSION:-}}"
if [[ -n "$version" ]]; then
  version_args=("-p:Version=$version" "-p:PackageVersion=$version"
    "-p:MinVerVersion=$version" "-p:MinVerVersionOverride=$version" -p:MinVerSkip=true
    -p:ContinuousIntegrationBuild=true)
fi

merge_coverage() (
  set -euo pipefail
  tool_path="$(mktemp -d)"
  trap 'rm -rf "$tool_path"' EXIT
  dotnet tool install dotnet-reportgenerator-globaltool --tool-path "$tool_path" --version 5.5.11
  "$tool_path/reportgenerator" "$@"
)

case "${1:-}" in
  restore)
    dotnet restore "$solution" -p:NuGetAudit=true -p:NuGetAuditMode=all "${version_args[@]}"
    ;;
  build)
    dotnet build "$solution" --no-restore --configuration "$config" "${version_args[@]}"
    ;;
  analyzers)
    dotnet build "$solution" --no-restore --no-incremental --configuration "$config" \
      -p:RunAnalyzers=true -p:RunAnalyzersDuringBuild=true "${version_args[@]}"
    ;;
  test)
    COVERAGE_MINIMUM=100.0
    COVERAGE_OUTPUT=artifacts/coverage
    COVERAGE_REPORT=artifacts/coverage-report
    dotnet test "$solution" --no-build --configuration "$config" --verbosity normal "${version_args[@]}"
    while IFS= read -r project; do
      framework="net8.0"
      if [[ "$project" == *"ControlPlane.Web.Tests"* ]]; then
        framework="net10.0"
      fi

      dotnet test "$project" \
        --no-build \
        --configuration "$config" \
        --framework "$framework" \
        --collect:"XPlat Code Coverage" \
        --settings coverlet.runsettings \
        --results-directory "$COVERAGE_OUTPUT" "${version_args[@]}"
    done < <(find tests -name '*.csproj' -type f | sort)

    merge_coverage \
      "-reports:$COVERAGE_OUTPUT/**/coverage.cobertura.xml" \
      "-targetdir:$COVERAGE_REPORT" \
      "-reporttypes:TextSummary;Cobertura" \
      "-verbosity:Warning"

    LINE_COVERAGE="$(awk -F': ' '/^  Line coverage:/ { gsub(/%/, "", $2); print $2 }' "$COVERAGE_REPORT/Summary.txt")"
    BRANCH_COVERAGE="$(awk -F': ' '/^  Branch coverage:/ { split($2, value, "%"); print value[1] }' "$COVERAGE_REPORT/Summary.txt")"

    echo "Line coverage: $LINE_COVERAGE%"
    echo "Branch coverage: $BRANCH_COVERAGE%"

    if [[ -f "$COVERAGE_REPORT/Cobertura.xml" ]]; then
      python3 - "$COVERAGE_REPORT/Cobertura.xml" <<'PY'
import sys
import xml.etree.ElementTree as ET

report = ET.parse(sys.argv[1])
for cls in report.findall('.//class'):
    for line in cls.findall('./lines/line'):
        if line.get('hits') == '0' or (
            line.get('branch') == 'true' and
            not line.get('condition-coverage', '').startswith('100%')
        ):
            print(f"Uncovered {cls.get('filename')}:{line.get('number')} "
                  f"hits={line.get('hits')} branches={line.get('condition-coverage', '-')}")
PY
    fi

    awk -v actual="$LINE_COVERAGE" -v minimum="$COVERAGE_MINIMUM" 'BEGIN { exit actual >= minimum ? 0 : 1 }' || {
      echo "Line coverage must be at least $COVERAGE_MINIMUM%."
      exit 1
    }
    awk -v actual="$BRANCH_COVERAGE" -v minimum="$COVERAGE_MINIMUM" 'BEGIN { exit actual >= minimum ? 0 : 1 }' || {
      echo "Branch coverage must be at least $COVERAGE_MINIMUM%."
      exit 1
    }
    ;;
  *)
    printf 'Usage: bash eng/verify.sh {restore|build|analyzers|test}\n' >&2
    exit 2
    ;;
esac

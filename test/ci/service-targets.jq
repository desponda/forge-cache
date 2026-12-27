def require(condition; problem): if condition then . else error(problem) end;

require(.version == 1 and (.packages | type == "array" and length == 1);
        "expected one Cargo format-version-1 service package")
| .packages[0]
| require(.name == "forge-service" and .manifest_path == $manifest;
          "unexpected service manifest")
| require((.targets | type == "array" and length > 0); "empty Cargo target inventory")
| .targets[]
| require((.kind | type == "array" and length == 1)
          and (.name | type == "string" and test("^[A-Za-z0-9_][A-Za-z0-9_-]*$"))
          and (.test | type == "boolean") and (.doctest | type == "boolean");
          "unsupported Cargo target shape")
| require((has("required-features") | not) or ."required-features" == [];
          "feature-gated target needs an explicit CI coverage decision")
| [.kind[0], .name, .test, .doctest]
| @tsv

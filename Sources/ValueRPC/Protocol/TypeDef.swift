//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// One positional argument: its kind, and whether it may be missing or Null.
public struct ArgDef: Sendable, Hashable {
    public var kind: Value.Kind
    public var required: Bool

    public init(_ kind: Value.Kind, required: Bool) {
        self.kind = kind
        self.required = required
    }

    public static let bool = ArgDef(.bool, required: true)
    public static let boolOpt = ArgDef(.bool, required: false)
    public static let number = ArgDef(.number, required: true)
    public static let numberOpt = ArgDef(.number, required: false)
    public static let string = ArgDef(.string, required: true)
    public static let stringOpt = ArgDef(.string, required: false)

    /// Whether a value is an argument of this definition: Null (or nothing)
    /// when it is optional, otherwise a value of its kind. Go's `VerifyArg`.
    public func verify(_ arg: Value?) -> Bool {
        guard let arg, arg.kind != .null else {
            return !required
        }
        return arg.kind == kind
    }
}

/// One named argument of a map of arguments.
public struct ParamDef: Sendable, Hashable {
    public var name: String
    public var kind: Value.Kind
    public var required: Bool

    public init(_ name: String, _ kind: Value.Kind, required: Bool) {
        self.name = name
        self.kind = kind
        self.required = required
    }

    /// Go's `VerifyParam`.
    public func verify(_ v: Value?) -> Bool {
        guard let v, v.kind != .null else {
            return !required
        }
        return v.kind == kind
    }
}

/// What a function takes or gives: anything, nothing, one argument, a list
/// of positional arguments, or a map of named ones. A server checks the
/// arguments of every request against the definition its function was added
/// with, and the result of a call against its result definition. Go's
/// `TypeDef` and its kinds.
public enum TypeDef: Sendable, Hashable {
    /// Anything at all.
    case any
    /// Nothing: no value, Null, an empty list or an empty map.
    case void
    /// One value.
    case arg(ArgDef)
    /// A list of exactly these positional arguments.
    case list([ArgDef])
    /// A map with these named arguments (others may be there too).
    case map([ParamDef])

    public static let bool = TypeDef.arg(.bool)
    public static let boolOpt = TypeDef.arg(.boolOpt)
    public static let number = TypeDef.arg(.number)
    public static let numberOpt = TypeDef.arg(.numberOpt)
    public static let string = TypeDef.arg(.string)
    public static let stringOpt = TypeDef.arg(.stringOpt)

    /// One argument of a kind. Go's `Arg`.
    public static func arg(_ kind: Value.Kind, required: Bool) -> TypeDef {
        .arg(ArgDef(kind, required: required))
    }

    /// Positional arguments. Go's `List`.
    public static func list(_ args: ArgDef...) -> TypeDef {
        .list(args)
    }

    /// Named arguments. Go's `Map`.
    public static func map(_ params: ParamDef...) -> TypeDef {
        .map(params)
    }

    /// Whether a value (nil for none) is of this definition. Go's `Verify`.
    public func verify(_ args: Value?) -> Bool {
        switch self {
        case .any:
            return true
        case .void:
            guard let args else {
                return true
            }
            switch args {
            case .null:
                return true
            case .list(let l):
                return l.count == 0
            case .map(let m):
                return m.count == 0
            default:
                return false
            }
        case .arg(let def):
            return def.verify(args)
        case .list(let defs):
            guard let args, args.kind != .null else {
                return defs.isEmpty
            }
            guard case .list(let l) = args else {
                return false
            }
            if l.count != defs.count {
                return false
            }
            for (i, def) in defs.enumerated() where !def.verify(l.value(at: i)) {
                return false
            }
            return true
        case .map(let params):
            guard let args, args.kind != .null else {
                return params.isEmpty
            }
            guard case .map(let m) = args else {
                return false
            }
            for p in params {
                let v = m.value(forKey: p.name)
                if v.kind == .null {
                    if p.required {
                        return false
                    }
                    continue
                }
                if !p.verify(v) {
                    return false
                }
            }
            return true
        }
    }
}

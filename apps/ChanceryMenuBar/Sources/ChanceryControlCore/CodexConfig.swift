import Foundation

struct MCPEntry: Decodable {
    struct Environment: Decodable { let PATH: String? }
    let command: String
    let args: [String]
    let disabled: Bool?
    let enabled: Bool?
    let env: Environment?
}

/// Read just the two Codex MCP tables. Tokenize strings before interpreting #, commas
/// or table headers so unrelated prompts cannot masquerade as registrations.
struct CodexConfig {
    private enum Token: Equatable {
        case string(String), bare(String)
        var key: String {
            switch self { case .string(let x), .bare(let x): x }
        }
    }

    private var input: Substring
    private enum ParseError: Error { case invalid }

    static func entry(in data: Data) -> MCPEntry? {
        guard let text = String(data: data, encoding: .utf8) else { return nil }
        var parser = CodexConfig(input: text[...])
        return try? parser.parse()
    }

    private mutating func parse() throws -> MCPEntry? {
        var table = ""
        var command: String?
        var args: [String]?
        var enabled: Bool?
        var path: String?
        while let line = try statement() {
            if line.first == .bare("[") {
                // Only dots outside quotes separate keys. A literal dotted name is a different table.
                let keys = line.dropFirst().dropLast()
                guard keys.enumerated().allSatisfy({ index, token in
                    index.isMultiple(of: 2) ? !token.key.contains(".") : token == .bare(".")
                }) else { table = ""; continue }
                table = keys.map(\.key).joined()
                continue
            }
            guard line.count >= 3, line[1] == .bare("=") else { continue }
            let value = Array(line.dropFirst(2))
            switch (table, line[0].key) {
            case ("mcp_servers.agent_chancery", "command"):
                guard command == nil, value.count == 1, case .string(let x) = value[0] else { return nil }
                command = x
            case ("mcp_servers.agent_chancery", "enabled"):
                guard enabled == nil, value == [.bare("true")] || value == [.bare("false")] else { return nil }
                enabled = value == [.bare("true")]
            case ("mcp_servers.agent_chancery", "args"):
                guard args == nil, value.first == .bare("["), value.last == .bare("]") else { return nil }
                var strings = [String]()
                for (i, token) in value.dropFirst().dropLast().enumerated() {
                    if i.isMultiple(of: 2), case .string(let x) = token {
                        strings.append(x)
                    } else if i.isMultiple(of: 2) || token != .bare(",") { return nil }
                }
                args = strings
            case ("mcp_servers.agent_chancery.env", "PATH"):
                guard path == nil, value.count == 1, case .string(let x) = value[0] else { return nil }
                path = x
            default: break
            }
        }
        guard let command, let args else { return nil }
        return MCPEntry(command: command, args: args, disabled: nil, enabled: enabled, env: .init(PATH: path))
    }

    private mutating func statement() throws -> [Token]? {
        var depth = 0
        var tokens = [Token]()
        while let ch = input.first {
            if ch.isNewline {
                input.removeFirst()
                if depth == 0 && !tokens.isEmpty { return tokens }
            } else if ch.isWhitespace {
                input.removeFirst()
            } else if ch == "#" {
                input = input.drop(while: { !$0.isNewline })
            } else if ch == "'" || ch == "\"" {
                tokens.append(.string(try quoted(ch)))
            } else if "[]=,.".contains(ch) {
                if ch == "[" { depth += 1 }
                if ch == "]" { depth -= 1 }
                guard depth >= 0 else { throw ParseError.invalid }
                tokens.append(.bare(String(input.removeFirst())))
            } else {
                let word = input.prefix { !$0.isWhitespace && !"[]=,.#'\"".contains($0) }
                tokens.append(.bare(String(word)))
                input = input.dropFirst(word.count)
            }
        }
        guard depth == 0 else { throw ParseError.invalid }
        return tokens.isEmpty ? nil : tokens
    }

    private mutating func quoted(_ quote: Character) throws -> String {
        let triple = String(repeating: quote, count: 3)
        let multiline = input.hasPrefix(triple)
        input.removeFirst(multiline ? 3 : 1)
        if multiline && input.first?.isNewline == true { input.removeFirst() }
        var result = ""
        while let ch = input.popFirst() {
            if ch == quote {
                if !multiline { return result }
                if input.hasPrefix(String(repeating: quote, count: 2)) {
                    input.removeFirst(2)
                    return result
                }
            }
            if ch.isNewline && !multiline { throw ParseError.invalid }
            if ch != "\\" || quote == "'" {
                result.append(ch)
                continue
            }
            guard let escape = input.popFirst() else { throw ParseError.invalid }
            switch escape {
            case "\\", "\"": result.append(escape)
            case "n": result.append("\n")
            case "r": result.append("\r")
            case "t": result.append("\t")
            case "b": result.append("\u{8}")
            case "f": result.append("\u{c}")
            case "u", "U":
                let count = escape == "u" ? 4 : 8
                guard input.count >= count, let number = UInt32(input.prefix(count), radix: 16),
                      let scalar = UnicodeScalar(number) else { throw ParseError.invalid }
                result.unicodeScalars.append(scalar)
                input.removeFirst(count)
            case _ where multiline && escape.isNewline: input = input.drop(while: \.isWhitespace)
            default: throw ParseError.invalid
            }
        }
        throw ParseError.invalid
    }
}

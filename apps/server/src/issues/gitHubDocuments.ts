/** GraphQL variables by name, each with the type it is declared as and the value it carries. */
export type GraphQlVariables = Readonly<Record<string, readonly [type: string, value: unknown]>>;

export interface GraphQlDocument {
  readonly query: string;
  readonly variables: Readonly<Record<string, unknown>>;
}

/**
 * One GraphQL document asking the same field for many items, each under its own alias, since GitHub
 * lacks bulk lookups. Values travel only as per-alias variables, never written into the document;
 * `shared` variables are declared once and `within` nests the fields. Null for no items.
 */
export function aliasedGraphQlDocument<Item, Variables extends GraphQlVariables>(input: {
  readonly operation: "query" | "mutation";
  /** The operation's name, which tells one batch from another in logs and recorded traffic. */
  readonly name?: string;
  readonly alias: string;
  readonly key?: (item: Item, index: number) => number;
  readonly items: ReadonlyArray<Item>;
  readonly variables: (item: Item) => Variables;
  readonly field: (
    placeholders: { readonly [Name in keyof Variables]: string },
    item: Item,
  ) => string;
  readonly shared?: GraphQlVariables;
  readonly within?: (fields: string) => string;
}): GraphQlDocument | null {
  if (input.items.length === 0) return null;
  const declarations: string[] = [];
  const variables: Record<string, unknown> = {};
  for (const [name, [type, value]] of Object.entries(input.shared ?? {})) {
    declarations.push(`$${name}: ${type}`);
    variables[name] = value;
  }
  const fields = input.items.map((item, index) => {
    const alias = `${input.alias}${input.key?.(item, index) ?? index}`;
    const placeholders: Record<string, string> = {};
    for (const [name, [type, value]] of Object.entries(input.variables(item))) {
      const variable = `${alias}_${name}`;
      declarations.push(`$${variable}: ${type}`);
      variables[variable] = value;
      placeholders[name] = `$${variable}`;
    }
    return `  ${alias}: ${input.field(placeholders as { readonly [Name in keyof Variables]: string }, item)}`;
  });
  const selection = fields.join("\n");
  const parameters = declarations.length === 0 ? "" : `(${declarations.join(", ")})`;
  return {
    query: `${input.operation}${input.name === undefined ? "" : ` ${input.name}`}${parameters} {\n${input.within?.(selection) ?? selection}\n}`,
    variables,
  };
}

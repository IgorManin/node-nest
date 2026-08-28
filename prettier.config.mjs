/** @type {import('prettier').Config} */
export default {
  semi: true,
  singleQuote: false,
  trailingComma: "all",
  printWidth: 100,
  plugins: ["prettier-plugin-embed", "prettier-plugin-sql-cst"],
  embeddedSqlTags: ["prisma.$queryRaw"],
  embeddedSqlPlugin: "prettier-plugin-sql-cst",
  embeddedSqlParser: "postgresql",
};

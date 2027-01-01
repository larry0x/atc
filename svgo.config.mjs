// SVGO configuration for deterministic, pretty-formatted SVG assets under
// `assets/`. Invoked by `just fmt-svg` and `just fmt-check-svg`.
//
// In SVGO v4, `preset-default` preserves `viewBox` by default.
export default {
  multipass: true,
  js2svg: {
    pretty: true,
    indent: 2,
    eol: "lf",
    finalNewline: true,
  },
  plugins: ["preset-default"],
};

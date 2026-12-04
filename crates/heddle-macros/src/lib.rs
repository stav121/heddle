//! Procedural macros for Heddle. Use them through the `heddle` facade
//! (`#[heddle::operator]`, `#[heddle::main]`, `#[heddle::step]`,
//! `#[heddle::workflow]`) or through `heddle-sdk`
//! (`#[heddle_sdk::operator]`); this crate is not meant to be a direct
//! dependency.
//!
//! Generated code names its support items through the facade's or the SDK's
//! hidden `__private` module, whichever the calling crate depends on, so a user
//! crate needs no other Heddle dependency.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use proc_macro_crate::{crate_name, FoundCrate};
use quote::{format_ident, quote, quote_spanned};
use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Expr, ExprLit, FnArg, ItemFn, Lit, Meta, MetaNameValue, PatType, ReturnType, Token, Type,
};

/// Turn an async function into a registered operator.
///
/// ```ignore
/// /// Refreshes a materialized view.
/// #[heddle::operator(kind = "acme.refresh_view")]
/// async fn refresh_view(ctx: &NodeRun, p: RefreshParams) -> Result<(), OperatorError> { .. }
/// ```
///
/// Arguments, in any order:
///
/// - exactly one params argument, `P` or `&P`, where `P: Deserialize +
///   JsonSchema` (and `Clone` when taken by value, since a retry runs the
///   function again);
/// - optionally `&NodeRun`, the node context.
///
/// The return type is `Result<(), OperatorError>` or
/// `Result<Outcome, OperatorError>`. The function's doc comment becomes the
/// operator summary. Attribute keys: `kind = "..."` (required) and
/// `shape = "action" | "branch"` (default `action`).
#[proc_macro_attribute]
pub fn operator(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand_operator(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// Run an async `main` as a Heddle program: builds the Tokio runtime, sets up
/// logging with Heddle's defaults, and turns an `Err` into a message on stderr
/// and a non-zero exit code.
///
/// ```ignore
/// #[heddle::main]
/// async fn main() -> heddle::Result<()> {
///     heddle::serve().run().await
/// }
/// ```
#[proc_macro_attribute]
pub fn main(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand_main(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// A tasklet step, reached through the `heddle` facade: tasklet's
/// `#[tasklet::step]` with `crate` set to the facade's re-export, so the
/// calling crate needs no `tasklet` dependency. Takes tasklet's arguments
/// (`name`, `timeout`, `retry`).
///
/// ```ignore
/// #[heddle::step(retry = RetryPolicy::fixed(3, Duration::from_secs(10)))]
/// async fn fetch(run: &Run, http: Shared<reqwest::Client>) -> StepResult<Export> { .. }
/// ```
#[proc_macro_attribute]
pub fn step(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand_step(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// Register a function returning a `Dag` as a code-first workflow.
///
/// ```ignore
/// #[heddle::workflow(id = "daily_orders_rs", schedule = "0 30 2 * * * *", retries = 2)]
/// fn daily_orders() -> Dag {
///     Dag::new().node(fetch).node(load)
/// }
/// ```
///
/// Keys match the workflow fields of a workflow file: `id` (required),
/// `name`, `description`, `tags = [..]`, one schedule (`schedule` for a cron
/// expression, `every`, `daily_at`, `hourly_at`, `manual`), `timezone`,
/// `enabled`, `catchup`, `max_active_runs`, `overlap`, `timeout`,
/// `resume_policy`, the node defaults `retries`, `retry_delay`,
/// `retry_backoff`, `retry_max_delay`, `retry_jitter`, `node_timeout`, `pool`,
/// and `params(name = value, ..)`. Ids, durations, enum values and cron
/// syntax are checked here; the rest when the workflow compiles at start-up.
#[proc_macro_attribute]
pub fn workflow(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand_workflow(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// The facade's path; `#[heddle::step]` and `#[heddle::workflow]` need the
/// facade, which re-exports tasklet and the code-first types.
fn facade() -> syn::Result<TokenStream2> {
    match crate_name("heddle") {
        Ok(FoundCrate::Itself) => Ok(quote!(::heddle)),
        Ok(FoundCrate::Name(name)) => {
            let ident = format_ident!("{}", name);
            Ok(quote!(::#ident))
        }
        Err(_) => Err(syn::Error::new(
            Span::call_site(),
            "this macro needs the `heddle` crate as a dependency",
        )),
    }
}

fn expand_step(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let args = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr.clone())?;
    if let Some(m) = args.iter().find(|m| m.path().is_ident("crate")) {
        return Err(syn::Error::new(
            m.span(),
            "#[heddle::step] sets `crate` itself; use #[tasklet::step] to choose another path",
        ));
    }
    let krate = facade()?;
    let path = format!("{}::__private::tasklet", krate.to_string().replace(' ', ""));
    let sep = if args.is_empty() { quote!() } else { quote!(,) };
    Ok(quote! {
        #[#krate::__private::tasklet::step(#attr #sep crate = #path)]
        #item
    })
}

fn expand_workflow(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let func: ItemFn = syn::parse2(item)?;
    let sig = &func.sig;
    if sig.asyncness.is_some() || !sig.inputs.is_empty() || !sig.generics.params.is_empty() {
        return Err(syn::Error::new(
            sig.span(),
            "#[heddle::workflow] goes on a plain `fn name() -> Dag` with no arguments",
        ));
    }
    if matches!(sig.output, ReturnType::Default) {
        return Err(syn::Error::new(
            sig.span(),
            "the workflow function must return a `Dag`",
        ));
    }
    let args = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let krate = facade()?;
    let mut fields = Vec::new();
    let mut id: Option<String> = None;
    let mut schedules = 0;
    for meta in &args {
        let key = meta
            .path()
            .get_ident()
            .map(ToString::to_string)
            .unwrap_or_default();
        let ident = format_ident!("{}", key);
        match (key.as_str(), meta) {
            ("id", Meta::NameValue(nv)) => {
                let v = string_value(&nv.value, "id")?;
                if !valid_workflow_id(&v) {
                    return Err(syn::Error::new(
                        nv.value.span(),
                        format!("workflow id `{v}` must match [a-z][a-z0-9_.-]{{0,63}}"),
                    ));
                }
                fields.push(quote!(id: #v));
                id = Some(v);
            }
            ("name" | "description" | "timezone" | "pool" | "daily_at", Meta::NameValue(nv)) => {
                let v = string_value(&nv.value, &key)?;
                schedules += usize::from(key == "daily_at");
                fields.push(quote!(#ident: ::core::option::Option::Some(#v)));
            }
            ("schedule", Meta::NameValue(nv)) => {
                let v = string_value(&nv.value, "schedule")?;
                if let Err(e) = <cron::Schedule as std::str::FromStr>::from_str(&v) {
                    // The parser's message repeats the expression; its last
                    // line says what is wrong.
                    let text = e.to_string();
                    let why = text.lines().last().unwrap_or_default().trim().to_string();
                    return Err(syn::Error::new(
                        nv.value.span(),
                        format!("`{v}` is not a 7-field cron expression (sec min hour day month weekday year): {why}"),
                    ));
                }
                schedules += 1;
                fields.push(quote!(schedule: ::core::option::Option::Some(#v)));
            }
            (
                "every" | "timeout" | "retry_delay" | "retry_max_delay" | "node_timeout",
                Meta::NameValue(nv),
            ) => {
                let v = string_value(&nv.value, &key)?;
                if !valid_duration(&v) {
                    return Err(syn::Error::new(
                        nv.value.span(),
                        format!(
                            "`{v}` is not a duration; write 10s, 5m, 2h, 1d or a number of seconds"
                        ),
                    ));
                }
                schedules += usize::from(key == "every");
                fields.push(quote!(#ident: ::core::option::Option::Some(#v)));
            }
            (
                "overlap" | "resume_policy" | "retry_backoff" | "retry_jitter",
                Meta::NameValue(nv),
            ) => {
                let v = string_value(&nv.value, &key)?;
                let allowed: &[&str] = match key.as_str() {
                    "overlap" => &["skip", "queue"],
                    "resume_policy" => &["fail", "retry_from_failed", "rerun"],
                    "retry_backoff" => &["fixed", "exponential"],
                    _ => &["none", "full", "equal"],
                };
                if !allowed.contains(&v.as_str()) {
                    return Err(syn::Error::new(
                        nv.value.span(),
                        format!("`{key}` must be one of {}", allowed.join(", ")),
                    ));
                }
                fields.push(quote!(#ident: ::core::option::Option::Some(#v)));
            }
            ("enabled" | "catchup", Meta::NameValue(nv)) => {
                let v = bool_value(&nv.value, &key)?;
                fields.push(quote!(#ident: ::core::option::Option::Some(#v)));
            }
            ("manual", Meta::Path(_)) => {
                schedules += 1;
                fields.push(quote!(manual: true));
            }
            ("manual", Meta::NameValue(nv)) => {
                let v = bool_value(&nv.value, "manual")?;
                schedules += usize::from(v);
                fields.push(quote!(manual: #v));
            }
            ("hourly_at" | "retries" | "max_active_runs", Meta::NameValue(nv)) => {
                let v = int_value(&nv.value, &key)?;
                if key == "hourly_at" {
                    if v > 59 {
                        return Err(syn::Error::new(
                            nv.value.span(),
                            "`hourly_at` is a minute, 0-59",
                        ));
                    }
                    schedules += 1;
                }
                fields.push(quote!(#ident: ::core::option::Option::Some(#v)));
            }
            ("tags", Meta::NameValue(nv)) => {
                let Expr::Array(arr) = &nv.value else {
                    return Err(syn::Error::new(
                        nv.value.span(),
                        "`tags` is a list of strings: tags = [\"a\", \"b\"]",
                    ));
                };
                let tags = arr
                    .elems
                    .iter()
                    .map(|e| string_value(e, "tags"))
                    .collect::<syn::Result<Vec<_>>>()?;
                fields.push(quote!(tags: &[#(#tags),*]));
            }
            ("params", Meta::List(list)) => {
                let items = Punctuated::<MetaNameValue, Token![,]>::parse_terminated
                    .parse2(list.tokens.clone())?;
                let mut pairs = Vec::new();
                for nv in &items {
                    let name = nv
                        .path
                        .get_ident()
                        .ok_or_else(|| {
                            syn::Error::new(nv.path.span(), "a param name is an identifier")
                        })?
                        .to_string();
                    let json = json_literal(&nv.value)?;
                    pairs.push(quote!((#name, #json)));
                }
                fields.push(quote!(params: &[#(#pairs),*]));
            }
            _ => {
                return Err(syn::Error::new(
                    meta.span(),
                    format!("unknown or malformed workflow attribute `{key}`"),
                ))
            }
        }
    }
    if id.is_none() {
        return Err(syn::Error::new(
            Span::call_site(),
            "missing `id`: write #[heddle::workflow(id = \"my_workflow\", ..)]",
        ));
    }
    if schedules > 1 {
        return Err(syn::Error::new(
            Span::call_site(),
            "set one of schedule, every, daily_at, hourly_at and manual",
        ));
    }

    let attrs = &func.attrs;
    let vis = &func.vis;
    let name = &sig.ident;
    let output = &sig.output;
    let body = &func.block;
    Ok(quote! {
        #(#attrs)*
        #vis fn #name() #output {
            // A closure, so a `return` in the body still gets the attributes.
            let __heddle_dag: #krate::Dag = (move || #body)();
            __heddle_dag.with_attrs(#krate::WorkflowAttrs {
                #(#fields,)*
                crate_name: ::core::env!("CARGO_PKG_NAME"),
                ..#krate::WorkflowAttrs::DEFAULT
            })
        }

        #krate::__private::inventory::submit! {
            #krate::__private::WorkflowRegistration { build: #name }
        }
    })
}

fn valid_workflow_id(id: &str) -> bool {
    let mut chars = id.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && id.len() <= 64
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "_.-".contains(c))
}

/// The duration forms workflow files accept: `10s`, `5m`, `2h`, `1d` or a
/// whole number of seconds.
fn valid_duration(s: &str) -> bool {
    let t = s.trim();
    let digits = t.chars().take_while(char::is_ascii_digit).count();
    digits > 0 && matches!(&t[digits..], "" | "s" | "m" | "h" | "d")
}

fn bool_value(value: &Expr, key: &str) -> syn::Result<bool> {
    match value {
        Expr::Lit(ExprLit {
            lit: Lit::Bool(b), ..
        }) => Ok(b.value),
        other => Err(syn::Error::new(
            other.span(),
            format!("`{key}` must be true or false"),
        )),
    }
}

fn int_value(value: &Expr, key: &str) -> syn::Result<u32> {
    match value {
        Expr::Lit(ExprLit {
            lit: Lit::Int(i), ..
        }) => i.base10_parse(),
        other => Err(syn::Error::new(
            other.span(),
            format!("`{key}` must be a whole number"),
        )),
    }
}

/// A literal param value as JSON text.
fn json_literal(value: &Expr) -> syn::Result<String> {
    match value {
        Expr::Lit(ExprLit { lit, .. }) => match lit {
            Lit::Bool(b) => Ok(b.value.to_string()),
            Lit::Int(i) => Ok(i.base10_digits().to_string()),
            Lit::Float(f) => Ok(f.base10_digits().to_string()),
            Lit::Str(s) => Ok(json_string(&s.value())),
            other => Err(syn::Error::new(
                other.span(),
                "a param is a string, number or boolean",
            )),
        },
        Expr::Unary(u) if matches!(u.op, syn::UnOp::Neg(_)) => {
            Ok(format!("-{}", json_literal(&u.expr)?))
        }
        other => Err(syn::Error::new(
            other.span(),
            "a param is a string, number or boolean literal",
        )),
    }
}

fn json_string(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The path to the crate that hosts `__private`: the facade when the caller
/// depends on it, the SDK otherwise.
fn support_crate(prefer_facade: bool) -> syn::Result<TokenStream2> {
    let candidates: &[(&str, &str)] = if prefer_facade {
        &[("heddle", "heddle"), ("heddle-sdk", "heddle_sdk")]
    } else {
        &[("heddle-sdk", "heddle_sdk"), ("heddle", "heddle")]
    };
    for (package, lib) in candidates {
        match crate_name(package) {
            // Inside the crate itself, `extern crate self as <lib>;` makes the
            // absolute path work in the library, its tests and its examples.
            Ok(FoundCrate::Itself) => {
                let ident = format_ident!("{}", lib);
                return Ok(quote!(::#ident));
            }
            Ok(FoundCrate::Name(name)) => {
                let ident = format_ident!("{}", name);
                return Ok(quote!(::#ident));
            }
            Err(_) => continue,
        }
    }
    Err(syn::Error::new(
        Span::call_site(),
        "this macro needs the `heddle` or `heddle-sdk` crate as a dependency",
    ))
}

fn expand_operator(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let func: ItemFn = syn::parse2(item)?;
    let args = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;

    let mut kind: Option<String> = None;
    let mut shape = quote!(action);
    for meta in &args {
        match meta {
            Meta::NameValue(MetaNameValue { path, value, .. }) if path.is_ident("kind") => {
                kind = Some(string_value(value, "kind")?);
            }
            Meta::NameValue(MetaNameValue { path, value, .. }) if path.is_ident("shape") => {
                shape = match string_value(value, "shape")?.as_str() {
                    "action" => quote!(action),
                    "branch" => quote!(branch),
                    other => {
                        return Err(syn::Error::new(
                            value.span(),
                            format!("unknown shape `{other}`; expected \"action\" or \"branch\""),
                        ))
                    }
                };
            }
            other => {
                return Err(syn::Error::new(
                    other.span(),
                    "unknown argument; expected `kind = \"...\"` or `shape = \"...\"`",
                ))
            }
        }
    }
    let kind = kind.ok_or_else(|| {
        syn::Error::new(
            Span::call_site(),
            "missing `kind`: write #[operator(kind = \"namespace.verb\")]",
        )
    })?;
    if kind.is_empty() {
        return Err(syn::Error::new(
            Span::call_site(),
            "`kind` must not be empty",
        ));
    }

    let sig = &func.sig;
    if sig.asyncness.is_none() {
        return Err(syn::Error::new(
            sig.fn_token.span(),
            "an operator function must be `async fn`",
        ));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new(
            sig.generics.span(),
            "an operator function cannot be generic",
        ));
    }
    if let Some(receiver) = sig.receiver() {
        return Err(syn::Error::new(
            receiver.span(),
            "an operator must be a free function, not a method",
        ));
    }
    match &sig.output {
        ReturnType::Type(_, ty) if is_result(ty) => {}
        other => {
            return Err(syn::Error::new(
                other.span(),
                "an operator function must return `Result<(), OperatorError>` or \
                 `Result<Outcome, OperatorError>`",
            ))
        }
    }

    // Classify the arguments: the context is the one `&NodeRun`; everything
    // else must be the single params argument.
    let mut ctx_seen = false;
    let mut params: Option<(Type, bool)> = None; // (type, by reference)
    let mut call_args = Vec::new();
    for input in &sig.inputs {
        let FnArg::Typed(PatType { ty, .. }) = input else {
            unreachable!("receivers were rejected above");
        };
        if is_node_run_ref(ty) {
            if ctx_seen {
                return Err(syn::Error::new(
                    ty.span(),
                    "only one `&NodeRun` argument is allowed",
                ));
            }
            ctx_seen = true;
            call_args.push(quote!(ctx));
            continue;
        }
        if params.is_some() {
            return Err(syn::Error::new(
                ty.span(),
                "an operator function takes exactly one params argument (plus an optional \
                 `&NodeRun`); put every parameter in the params struct",
            ));
        }
        match &**ty {
            Type::Reference(r) if r.mutability.is_none() => {
                params = Some(((*r.elem).clone(), true));
                call_args.push(quote!(&self.0));
            }
            Type::Reference(r) => {
                return Err(syn::Error::new(
                    r.span(),
                    "the params argument cannot be `&mut`; take it by value or by `&`",
                ))
            }
            other => {
                params = Some((other.clone(), false));
                call_args.push(quote_spanned!(other.span()=> ::core::clone::Clone::clone(&self.0)));
            }
        }
    }
    let Some((params_ty, _by_ref)) = params else {
        return Err(syn::Error::new(
            sig.inputs.span(),
            "an operator function needs a params argument; use an empty struct if it takes none",
        ));
    };

    let krate = support_crate(false)?;
    let name = &sig.ident;
    let struct_name = format_ident!("__HeddleOperator_{}", name);
    let summary = doc_summary(&func);

    Ok(quote! {
        #func

        #[doc(hidden)]
        #[allow(non_camel_case_types)]
        struct #struct_name(#params_ty);

        #[#krate::__private::async_trait]
        impl #krate::Operator for #struct_name {
            type Params = #params_ty;

            fn spec() -> #krate::OperatorSpec {
                #krate::OperatorSpec::#shape(#kind, #summary)
            }

            fn build(
                params: Self::Params,
                _conns: &#krate::Connections,
            ) -> ::core::result::Result<Self, #krate::OperatorError> {
                ::core::result::Result::Ok(#struct_name(params))
            }

            async fn run(
                &self,
                ctx: &#krate::NodeRun,
            ) -> ::core::result::Result<#krate::Outcome, #krate::OperatorError> {
                let _ = ctx;
                let result: ::core::result::Result<_, #krate::OperatorError> =
                    #name(#(#call_args),*).await;
                result.map(#krate::__private::IntoOutcome::into_outcome)
            }
        }

        #krate::__private::inventory::submit! {
            #krate::OperatorRegistration::of::<#struct_name>(::core::env!("CARGO_PKG_NAME"))
        }
    })
}

fn expand_main(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    if !attr.is_empty() {
        return Err(syn::Error::new(
            attr.span(),
            "#[heddle::main] takes no arguments",
        ));
    }
    let func: ItemFn = syn::parse2(item)?;
    let sig = &func.sig;
    if sig.ident != "main" {
        return Err(syn::Error::new(
            sig.ident.span(),
            "#[heddle::main] goes on `fn main`",
        ));
    }
    if sig.asyncness.is_none() {
        return Err(syn::Error::new(
            sig.fn_token.span(),
            "#[heddle::main] needs `async fn main`",
        ));
    }
    if !sig.inputs.is_empty() {
        return Err(syn::Error::new(
            sig.inputs.span(),
            "`main` takes no arguments",
        ));
    }
    let krate = support_crate(true)?;
    let body = &func.block;
    let output = match &sig.output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, ty) => quote!(#ty),
    };
    let attrs = &func.attrs;
    Ok(quote! {
        #(#attrs)*
        fn main() {
            #krate::__private::run_main(
                ::core::env!("CARGO_CRATE_NAME"),
                async move { let result: #output = async move #body.await; result },
            )
        }
    })
}

fn string_value(value: &Expr, key: &str) -> syn::Result<String> {
    match value {
        Expr::Lit(ExprLit {
            lit: Lit::Str(s), ..
        }) => Ok(s.value()),
        other => Err(syn::Error::new(
            other.span(),
            format!("`{key}` must be a string literal"),
        )),
    }
}

/// Whether `ty` is `&NodeRun` or `&path::to::NodeRun`.
fn is_node_run_ref(ty: &Type) -> bool {
    match ty {
        Type::Reference(r) if r.mutability.is_none() => match &*r.elem {
            Type::Path(p) => p
                .path
                .segments
                .last()
                .is_some_and(|s| s.ident == "NodeRun" && s.arguments.is_empty()),
            _ => false,
        },
        _ => false,
    }
}

/// Whether `ty` names a type called `Result` (any path).
fn is_result(ty: &Type) -> bool {
    match ty {
        Type::Path(p) => p.path.segments.last().is_some_and(|s| s.ident == "Result"),
        _ => false,
    }
}

/// The first paragraph of the function's doc comment, joined into one line.
fn doc_summary(func: &ItemFn) -> String {
    let mut lines = Vec::new();
    for attr in &func.attrs {
        if !attr.path().is_ident("doc") {
            continue;
        }
        if let Meta::NameValue(MetaNameValue {
            value: Expr::Lit(ExprLit {
                lit: Lit::Str(s), ..
            }),
            ..
        }) = &attr.meta
        {
            let line = s.value();
            let line = line.trim();
            if line.is_empty() {
                if !lines.is_empty() {
                    break;
                }
                continue;
            }
            lines.push(line.to_string());
        }
    }
    lines.join(" ")
}

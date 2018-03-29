# MFODL parser

## MFODL

As introduced in the [paper](https://people.inf.ethz.ch/ioannisl/mfodl.pdf).

## API

The MFODL parser can be used in one of two ways:

### Command line interpreter
This is a convenient way to parse queries interactively and see the results they produce. To run it, use the following command:

```bash
cargo run --bin cli
```

Type in the query you want to parse. This will produce one of two results:
 * The formula syntax tree, if the query was well-formed,
 * FormulaError, if not.

To exit the interpreter, type ```q```.

### From your own project
You will have to clone this repository and set the following dependency in your Cargo.toml file:

```toml
[dependencies]
parser = {path = "path/to/mfodl_parser"}
```

The path should be relative to your Cargo.toml file.

## Syntax

There are formulas and regular expressions. 

### Formulas

#### Facts
Facts can have one or multiple parameters of the following types:
 * String

```bash
> p('foo')
Fact("p", ["foo"])
```
 
 * Integer

```bash
> r(4)
Fact("r", ["4"])
```

 * Variable names

```
> q(x)
Fact("q", ["x"])
```

 * Multiple parameters

```bash
> p(1, 2, 3)
Fact("p", ["1", "2", "3"])
> p('hello', 'world')
Fact("p", ["hello", "world"])
> p(1, 'hello', x)
Fact("p", ["1", "hello", "x"])
```

#### not

```bash
> ~p(4)
Not(Fact("p", ["4"]))
```

#### and

```bash
> p(4) && r(5)
And(Fact("p", ["4"]), Fact("r", ["5"]))
```

#### exists

```bash
> Ex.p(4)
Exists("x", Fact("p", ["4"]))
```

#### temporal

```bash
# < regex |[start_time, end_time]
> <@|[0, 1]
Temporal(Stub, 0, 1)

```

### Regular expressons

All regular expressions need to go inside a temporal formula.

#### stub 

```bash
> <@|[0, 1]
Temporal(Stub, 0, 1)
```

#### eval 

```bash
> <p(4)?|[0, 1]
Temporal(Eval(Fact("p", ["4"])),0, 1)
```

#### union 

```bash
> < @ + @ |[0, 1]
Temporal(Union(Stub, Stub),0, 1)
> < p(4)? + p(5)? |[0, 1]
Temporal(Union(Eval(Fact("p", ["4"]), Eval(Fact("p", ["5"])))),0, 1)
```

#### concat

```bash
> < p(4) . p(5) |[0, 1]
Temporal(Concat(Fact("p", ["4"]), Fact("p", ["5"])),0, 1)
```

### Operator precedence

By default, binary operators like ```&&```, ```+``` and ```.``` are right-associative, which means that ```p(4)&&p(4)&&p(4)``` will be parsed as ```p(4)&&(p(4)&&p(4))```.


Parentheses take precedence over all other rules.

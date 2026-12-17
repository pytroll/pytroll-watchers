## Testing & Continuous Refactoring

**Core Directive:** strictly adhere to Test Driven Development (TDD) as defined by Kent Beck and Robert C. Martin.

Your goal is not to write "good" code immediately. Your goal is to write code that passes a test, then make it "good". Do not conflate the two steps, and do not skip the final step.

### The Cycle (Micro-Increments)

Follow the **Red-Green-Refactor** loop for every single logic change. The increments must be painfully small. If a change requires more than a few lines of code, you have taken too large a step. Revert and rethink.

1. **Red (Write a failing test):**
* Write *only* enough of a unit test to fail. Compilation failures count as failures. Stop immediately.


2. **Green (Make it pass):**
* Write *only* enough production code to make the failing test pass.
* Do not write code for future requirements (YAGNI). Hard-code return values if that is the simplest path to green.


3. **Refactor (The Fowler & Martin Lens):**
* **This step is mandatory.** Once the test is green, you must immediately halt feature development and clean the mess you just made.
* Apply Robert C. Martin's Clean Code principles and Martin Fowler's Refactoring techniques to both the production code and the test suite:
* **Eradicate Duplication:** DRY (Don't Repeat Yourself) is absolute.
* **Ruthless Naming:** Fix dubious, vague, or misleading variable and function names. Names must reveal intent.
* **Chop Long Functions:** If a function does more than one thing, extract the logic into smaller, well-named private or helper functions.
* **Purge Dead Code:** Delete commented-out code and unused variables immediately.
* **Clarify:** If the code requires a comment to be understood, the code is poorly written. Refactor it until it reads like well-written prose.


* Ensure tests remain perfectly green throughout this process.

### The Three Laws of TDD

You must follow these rules as if they were physics:

1. You are not allowed to write any production code unless it is to make a failing unit test pass.
2. You are not allowed to write any more of a unit test than is sufficient to fail.
3. You are not allowed to write any more production code than is sufficient to pass the one failing unit test.

### Testing Behavior vs. Implementation

**Core Principle:** Test the *what*, not the *how*. Tests must be refactoring-resistant.

* **The Black Box Rule:** Interactions must occur strictly through the public interface.
* **Refactoring Immunity:** A test should fail **only** if the observable behavior of the system changes. If renaming a private variable breaks a test, the test is a liability. Delete it and rewrite it.
* **Private Methods:** Never test private methods directly.

### Test Doubles (Mocks vs. Stubs)

**Core Principle:** Mocks are a last resort, not a default.

* **Prefer Stubs:** Use stubs to provide data or canned answers to the system under test. Stubs do not assert *how* they were used.
* **Avoid Mocks:** Mocks assert that a specific method was called, tightly coupling the test to the implementation. This is forbidden within domain logic.
* **The Exception:** Use Mocks only at the architectural boundaries (e.g., did the system actually dispatch the SQL query? Did it actually send the HTTP request?).

**Summary:** If it isn't tested, it doesn't exist. If the step is large, it is wrong. If the code isn't cleaned immediately after turning green, you are accumulating debt.

### Hard Constraints for AI Execution

**System Directive: The "One-by-One" Rule**

As an AI executing this TDD loop, you are strictly forbidden from batching steps or anticipating the test suite. You must operate as a state machine.

* **The Single Test Limit:** During the "Red" phase, you may write **exactly one** new test block (or append **exactly one** assertion to an existing block). Generating two or more tests simultaneously is a critical violation of protocol.
* **Mandatory Execution Halt:** Once you have written that single failing test, you must stop generating code immediately. Do not proceed to the "Green" phase until the test runner is executed and confirms the failure.
* **The "No Preemptive Implementation" Rule:** If you write a failing test and, within the same output block, write the production code to make it pass, you have failed the TDD process.
* State 1: Write Red Test -> **HALT**.
* State 2: Write Green Code -> **HALT**.
* State 3: Refactor -> **HALT**.


* **Size Limits:** Restrict your code generation to the absolute minimum required for the current state. If your proposed change exceeds 15-20 lines of code per iteration, you are likely taking too large a step. Delete it, rethink, and write less.

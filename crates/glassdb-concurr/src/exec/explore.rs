//! Bounded enumeration of the choices of a simulation run.
//!
//! A run makes a sequence of choices. The scheduler makes one choice at each
//! step with more than one ready task, and test code can add its own choices
//! with [`choose`], for example the latency of a backend operation. Choice 0 is
//! the default. For the scheduler, the default continues the task that ran
//! last while it is ready, and otherwise runs the lowest ready task. Choice `k`
//! runs the `k`-th ready task after the default one, in [`TaskId`] order, and
//! wraps around after the highest one.
//!
//! A *deviation* is a choice other than 0. [`explore`] runs the sequences of
//! choices level by level: first the one with no deviation, then every one
//! with 1 deviation, then every one with 2 deviations, and so on. This is
//! delay-bounded scheduling (Emmi, Qadeer, Rakamarić, POPL 2011), extended to
//! the choices of test code. With `n` choices of `b` options each, level `d`
//! has about `C(n, d) * (b - 1)^d` runs. The run budget sets the depth: if
//! the next level has more runs than the budget has left, [`explore`] runs a
//! random sample of that level, and then stops.
//!
//! Only the choices inside a [`focus`] count. Outside it, [`choose`] returns 0,
//! so that the setup of a scenario does not use up the run budget. The focus is on
//! the thread of the run, not on a task, so the choices of every task count
//! while a focus lives.

use std::cell::RefCell;
use std::fmt;
use std::str::FromStr;

use super::executor::block_on_with;
use super::scheduler::{Scheduler, TaskId};
use crate::Rng;

/// The deviations of one run: `(decision, choice)` pairs in increasing
/// decision order. Decisions count from 1, and only the choices with more than
/// one option inside a [`focus`] are decisions.
///
/// A plan displays as `decision:choice` pairs with commas between them, for
/// example `6:1,9:2`, and parses from the same text. The plan with no
/// deviations is the empty text.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan(pub Vec<(u64, u32)>);

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, (decision, choice)) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str(",")?;
            }
            write!(f, "{decision}:{choice}")?;
        }
        Ok(())
    }
}

impl FromStr for Plan {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.is_empty() {
            return Ok(Plan::default());
        }
        let deviation = |pair: &str| {
            let (decision, choice) = pair.split_once(':')?;
            Some((decision.parse().ok()?, choice.parse().ok()?))
        };
        let plan: Vec<(u64, u32)> = text
            .split(',')
            .map(|pair| deviation(pair).ok_or_else(|| format!("{pair:?} is not decision:choice")))
            .collect::<Result<_, _>>()?;
        let valid = plan
            .iter()
            .all(|(decision, choice)| *decision > 0 && *choice > 0)
            && plan.windows(2).all(|pair| pair[0].0 < pair[1].0);
        if !valid {
            return Err(format!(
                "{text:?} must have decisions from 1 in increasing order, and choices from 1"
            ));
        }
        Ok(Plan(plan))
    }
}

/// The run budget of an exploration, and the seed of its sample.
#[derive(Clone, Copy, Debug)]
pub struct Bound {
    /// The largest number of runs. It must be at least 1.
    pub max_runs: u64,
    /// The seed of the sample of the last level.
    pub sample_seed: u64,
}

/// The result of an exploration.
#[derive(Clone, Copy, Debug, Default)]
pub struct Explored {
    /// The runs.
    pub runs: u64,
    /// The exploration ran every plan with at most this number of deviations.
    pub deviations: u32,
    /// True if the exploration ran every plan.
    pub complete: bool,
    /// The largest number of decisions of one run.
    pub max_decisions: u64,
}

/// The choices of the run on this thread.
struct Choices {
    plan: Vec<(u64, u32)>,
    /// The index of the next entry of `plan`.
    next: usize,
    /// The number of options of each decision so far.
    options: Vec<u32>,
    /// The number of live [`Focus`] guards.
    focus: u32,
}

thread_local! {
    static CHOICES: RefCell<Option<Choices>> = const { RefCell::new(None) };
}

/// Returns a choice in `0..options`. It is 0 outside an exploration, outside a
/// [`focus`], and when the plan of the run has no deviation at this decision.
pub fn choose(options: u32) -> u32 {
    if options <= 1 {
        return 0;
    }
    CHOICES.with_borrow_mut(|choices| {
        let Some(c) = choices.as_mut().filter(|c| c.focus > 0) else {
            return 0;
        };
        c.options.push(options);
        let decision = c.options.len() as u64;
        match c.plan.get(c.next) {
            Some((d, choice)) if *d == decision => {
                // A plan comes from an earlier run with the same choices
                // before this decision. A choice out of range means that the
                // run does not repeat.
                assert!(
                    *choice < options,
                    "decision {decision} has {options} options, not more than {choice}: \
                     the run does not repeat"
                );
                c.next += 1;
                *choice
            }
            _ => 0,
        }
    })
}

/// Makes the choices count while the guard lives.
#[must_use = "the choices count only while the guard lives"]
pub struct Focus(());

/// Returns a guard that makes the choices of the run count while it lives.
pub fn focus() -> Focus {
    CHOICES.with_borrow_mut(|choices| {
        if let Some(c) = choices {
            c.focus += 1;
        }
    });
    Focus(())
}

impl Drop for Focus {
    fn drop(&mut self) {
        CHOICES.with_borrow_mut(|choices| {
            if let Some(c) = choices {
                c.focus -= 1;
            }
        });
    }
}

/// Runs `scenario` once for each plan, level by level, until the runs reach
/// `bound.max_runs` or no plan is left. Each run uses `entropy_seed`, so that
/// only the choices change between runs.
///
/// If a run panics, the panic message comes after a line with the [`Plan`]
/// of the run. [`replay`] runs that plan again.
pub fn explore<F, Fut>(bound: Bound, entropy_seed: u64, mut scenario: F) -> Explored
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()> + 'static,
{
    assert!(bound.max_runs > 0, "an exploration needs at least 1 run");
    let mut explored = Explored::default();
    let mut run_plan = |plan: &Plan, explored: &mut Explored| {
        explored.runs += 1;
        let options = run(plan, entropy_seed, scenario());
        explored.max_decisions = explored.max_decisions.max(options.len() as u64);
        options
    };
    let mut level = vec![Plan::default()];
    loop {
        let parents: Vec<Parent> = level
            .into_iter()
            .map(|plan| {
                let options = run_plan(&plan, &mut explored);
                Parent::new(plan, options)
            })
            .collect();
        let children: u64 = parents.iter().map(Parent::children).sum();
        if children == 0 {
            explored.complete = true;
            return explored;
        }
        let left = bound.max_runs - explored.runs;
        if children <= left {
            level = parents.iter().flat_map(Parent::child_plans).collect();
            explored.deviations += 1;
            continue;
        }
        let mut rng = Rng::new(bound.sample_seed);
        let mut picks =
            rand::seq::index::sample(&mut rng, children as usize, left as usize).into_vec();
        picks.sort_unstable();
        let mut picks = picks.into_iter().peekable();
        let mut first = 0;
        for parent in &parents {
            let end = first + parent.children() as usize;
            while let Some(pick) = picks.next_if(|pick| *pick < end) {
                run_plan(&parent.child_plan(pick - first), &mut explored);
            }
            first = end;
        }
        return explored;
    }
}

/// A plan that ran, with the options of its decisions after its last
/// deviation. Its children add one deviation at one of these decisions, so
/// that each plan has one parent only.
struct Parent {
    plan: Plan,
    /// The first decision of `options`.
    first: u64,
    options: Vec<u32>,
}

impl Parent {
    fn new(plan: Plan, mut options: Vec<u32>) -> Self {
        let last = plan.0.last().map_or(0, |(decision, _)| *decision);
        let options = options.split_off(last as usize);
        Self {
            plan,
            first: last + 1,
            options,
        }
    }

    fn children(&self) -> u64 {
        self.options.iter().map(|count| u64::from(count - 1)).sum()
    }

    /// Returns the children in decision order, and in choice order for each
    /// decision.
    fn child_plans(&self) -> impl Iterator<Item = Plan> + '_ {
        (self.first..)
            .zip(&self.options)
            .flat_map(move |(decision, count)| {
                (1..*count).map(move |choice| self.child(decision, choice))
            })
    }

    /// Returns child `index` of [`Parent::child_plans`].
    fn child_plan(&self, mut index: usize) -> Plan {
        for (decision, count) in (self.first..).zip(&self.options) {
            let choices = (count - 1) as usize;
            if index < choices {
                return self.child(decision, index as u32 + 1);
            }
            index -= choices;
        }
        unreachable!("the parent has fewer children than the index")
    }

    fn child(&self, decision: u64, choice: u32) -> Plan {
        let mut plan = self.plan.clone();
        plan.0.push((decision, choice));
        plan
    }
}

/// Runs `scenario` with the choices of `plan`.
pub fn replay<Fut>(plan: &Plan, entropy_seed: u64, scenario: Fut)
where
    Fut: Future<Output = ()> + 'static,
{
    run(plan, entropy_seed, scenario);
}

/// Runs one plan and returns the number of options of each decision.
fn run<Fut>(plan: &Plan, entropy_seed: u64, scenario: Fut) -> Vec<u32>
where
    Fut: Future<Output = ()> + 'static,
{
    CHOICES.set(Some(Choices {
        plan: plan.0.clone(),
        next: 0,
        options: Vec::new(),
        focus: 0,
    }));
    let report = ReportOnPanic(plan);
    block_on_with(DeviationScheduler::default(), entropy_seed, scenario);
    let choices = CHOICES.take().expect("the run removed its choices");
    // A plan comes from an earlier run, so the run reaches each of its
    // decisions.
    assert!(
        choices.next == choices.plan.len(),
        "the run made {} decisions, and did not reach decision {}: the run does not repeat",
        choices.options.len(),
        choices.plan[choices.next].0
    );
    std::mem::forget(report);
    choices.options
}

/// Prints the plan of a run that panics, and ends the exploration on this
/// thread.
struct ReportOnPanic<'a>(&'a Plan);

impl Drop for ReportOnPanic<'_> {
    fn drop(&mut self) {
        CHOICES.set(None);
        eprintln!("the run of the plan \"{}\" failed", self.0);
    }
}

/// Schedules by [`choose`], from the default of the module documentation.
#[derive(Default)]
struct DeviationScheduler {
    last: Option<TaskId>,
}

impl Scheduler for DeviationScheduler {
    fn pick(&mut self, ready: &[TaskId]) -> usize {
        let default = self
            .last
            .and_then(|last| ready.iter().position(|t| *t == last))
            .unwrap_or(0);
        let idx = (default + choose(ready.len() as u32) as usize) % ready.len();
        self.last = Some(ready[idx]);
        idx
    }
}

#[cfg(test)]
mod sim_tests {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    use super::super::executor::{DetYield, det_spawn};
    use super::*;

    // Two tasks that each push their id twice, with a yield between pushes.
    async fn two_tasks(log: Arc<Mutex<BTreeSet<Vec<u32>>>>) {
        let _focus = focus();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for i in 0..2u32 {
            let order = Arc::clone(&order);
            handles.push(det_spawn(async move {
                for _ in 0..2 {
                    order.lock().unwrap().push(i);
                    DetYield::default().await;
                }
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        let order = order.lock().unwrap().clone();
        log.lock().unwrap().insert(order);
    }

    fn orders(max_runs: u64, sample_seed: u64) -> (Explored, BTreeSet<Vec<u32>>) {
        let log = Arc::new(Mutex::new(BTreeSet::new()));
        let bound = Bound {
            max_runs,
            sample_seed,
        };
        let explored = explore(bound, 0, || two_tasks(Arc::clone(&log)));
        let orders = log.lock().unwrap().clone();
        (explored, orders)
    }

    #[test]
    fn one_run_runs_the_default_schedule_only() {
        let (explored, orders) = orders(1, 0);
        assert_eq!(explored.runs, 1);
        assert_eq!(explored.deviations, 0);
        assert!(!explored.complete);
        assert_eq!(orders, BTreeSet::from([vec![0, 0, 1, 1]]));
    }

    #[test]
    fn a_large_budget_reaches_every_interleaving() {
        let (explored, orders) = orders(1000, 0);
        assert!(explored.complete);
        // The 6 orders of two pairs of pushes.
        assert_eq!(orders.len(), 6, "{orders:?}");
    }

    #[test]
    fn a_budget_between_levels_samples_the_next_level() {
        // Two decisions of 3 options each, so the second level has 4 plans.
        let sample = |sample_seed| {
            let runs = Arc::new(Mutex::new(Vec::new()));
            let bound = Bound {
                max_runs: 3,
                sample_seed,
            };
            let r = Arc::clone(&runs);
            let explored = explore(bound, 0, move || {
                let r = Arc::clone(&r);
                async move {
                    let _focus = focus();
                    r.lock().unwrap().push([choose(3), choose(3)]);
                }
            });
            assert_eq!(explored.runs, 3);
            assert_eq!(explored.deviations, 0);
            assert!(!explored.complete);
            runs.lock().unwrap().clone()
        };
        let runs = sample(7);
        assert_eq!(runs[0], [0, 0]);
        // Two different plans of the second level, with 1 deviation each.
        assert_ne!(runs[1], runs[2]);
        for run in &runs[1..] {
            assert_eq!(
                run.iter().filter(|choice| **choice != 0).count(),
                1,
                "{runs:?}"
            );
        }
        // The same seed samples the same plans.
        assert_eq!(sample(7), runs);
    }

    #[test]
    fn choices_outside_a_focus_are_not_decisions() {
        let decisions = Arc::new(Mutex::new(Vec::new()));
        let bound = Bound {
            max_runs: 100,
            sample_seed: 0,
        };
        let d = Arc::clone(&decisions);
        let explored = explore(bound, 0, move || {
            let d = Arc::clone(&d);
            async move {
                let outside = choose(3);
                let _focus = focus();
                d.lock().unwrap().push((outside, choose(3)));
            }
        });
        assert_eq!(explored.runs, 3);
        assert!(explored.complete);
        assert_eq!(*decisions.lock().unwrap(), vec![(0, 0), (0, 1), (0, 2)]);
    }

    #[test]
    fn a_plan_parses_from_its_display() {
        for plan in [
            Plan::default(),
            Plan(vec![(6, 1)]),
            Plan(vec![(2, 1), (9, 2)]),
        ] {
            assert_eq!(plan.to_string().parse::<Plan>(), Ok(plan));
        }
        assert_eq!(Plan(vec![(2, 1), (9, 2)]).to_string(), "2:1,9:2");
        for text in ["6", "6:x", "0:1", "6:0", "9:1,2:1", "2:1,2:2"] {
            assert!(text.parse::<Plan>().is_err(), "{text}");
        }
    }

    #[test]
    #[should_panic(expected = "the run does not repeat")]
    fn replay_fails_for_a_decision_that_the_run_does_not_reach() {
        replay(&Plan(vec![(100, 1)]), 0, two_tasks(Arc::default()));
    }

    #[test]
    fn replay_repeats_a_plan() {
        let first = Arc::new(Mutex::new(BTreeSet::new()));
        let second = Arc::new(Mutex::new(BTreeSet::new()));
        let plan = Plan(vec![(2, 1)]);
        replay(&plan, 0, two_tasks(Arc::clone(&first)));
        replay(&plan, 0, two_tasks(Arc::clone(&second)));
        assert_eq!(*first.lock().unwrap(), *second.lock().unwrap());
        // The plan changes the default order.
        assert_ne!(*first.lock().unwrap(), BTreeSet::from([vec![0, 0, 1, 1]]));
    }
}

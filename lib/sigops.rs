//! Consensus sigop cost, as Bitcoin Core counts it.
//!
//! `Transaction::total_sigop_cost` from `bitcoin` can count too few sigops in
//! P2SH and P2WSH scripts, since it reuses the number before a multisig opcode
//! for later multisig opcodes.

use bitcoin::{
    OutPoint, Script, Transaction, TxIn, constants::WITNESS_SCALE_FACTOR,
    opcodes::all as opcodes, script,
};

/// Bitcoin Core's `MAX_PUBKEYS_PER_MULTISIG`
const MAX_PUBKEYS_PER_MULTISIG: u64 = 20;

/// Sigops in a redeem script or witness script, as Bitcoin Core's
/// `CScript::GetSigOpCount(/*fAccurate=*/true)`
fn count_script_sigops(script: &Script) -> u64 {
    let mut sigops = 0;
    // Set only if the previous instruction pushed a number from 1 to 16
    let mut pushnum = None;
    for instruction in script.instructions() {
        let Ok(instruction) = instruction else {
            break;
        };
        let opcode = match instruction {
            script::Instruction::Op(opcode) => opcode,
            script::Instruction::PushBytes(_) => {
                pushnum = None;
                continue;
            }
        };
        match opcode {
            opcodes::OP_CHECKSIG | opcodes::OP_CHECKSIGVERIFY => sigops += 1,
            opcodes::OP_CHECKMULTISIG | opcodes::OP_CHECKMULTISIGVERIFY => {
                sigops += pushnum.unwrap_or(MAX_PUBKEYS_PER_MULTISIG);
            }
            _ => (),
        }
        pushnum = match opcode.to_u8() {
            op @ 0x51..=0x60 => Some(u64::from(op - 0x50)),
            _ => None,
        };
    }
    sigops
}

fn p2sh_and_witness_sigop_cost(input: &TxIn, spent_spk: &Script) -> u64 {
    let redeem_script = if spent_spk.is_p2sh() {
        // Pushes of numbers are opcodes, and push no script
        let last_push = input
            .script_sig
            .is_push_only()
            .then(|| input.script_sig.instructions().last());
        let Some(Some(Ok(script::Instruction::PushBytes(redeem_script)))) =
            last_push
        else {
            return 0;
        };
        Some(Script::from_bytes(redeem_script.as_bytes()))
    } else {
        None
    };
    let p2sh_cost = redeem_script.map_or(0, |script| {
        count_script_sigops(script) * WITNESS_SCALE_FACTOR as u64
    });
    let witness_program = redeem_script.unwrap_or(spent_spk);
    let witness_cost = if witness_program.is_p2wpkh() {
        1
    } else if witness_program.is_p2wsh() {
        input.witness.last().map_or(0, |witness_script| {
            count_script_sigops(Script::from_bytes(witness_script))
        })
    } else {
        0
    };
    p2sh_cost + witness_cost
}

/// Sigop cost of a non-coinbase tx, as Bitcoin Core's
/// `GetTransactionSigOpCost`. `None` if `spent_spk` returns `None`.
pub(crate) fn sigop_cost<'a>(
    tx: &Transaction,
    spent_spk: impl Fn(&OutPoint) -> Option<&'a Script>,
) -> Option<u64> {
    // Without spent outputs, only `scriptSig`s and outputs are counted
    let mut cost = tx.total_sigop_cost(|_| None) as u64;
    for input in &tx.input {
        cost += p2sh_and_witness_sigop_cost(
            input,
            spent_spk(&input.previous_output)?,
        );
    }
    Some(cost)
}

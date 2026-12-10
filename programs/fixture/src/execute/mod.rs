use delegation_program_interface::{self as dpi, RETURN_DELEGATED_ACCOUNT_DISCRIMINATOR};
use instruction::Instruction as SolanaInstruction;
use pubkey::Pubkey;
use sdk::{
    consts::EXTERNAL_UNDELEGATE_DISCRIMINATOR,
    cpi::{delegate_account, undelegate_account, DelegateAccounts, DelegateConfig},
    delegation::{
        delegate_accounts as delegate_accounts_v2, DelegateAccounts as DelegateAccountsV2,
        DelegateEntry as DelegateEntryV2,
    },
    utils::{create_pda, grow_account},
};
use solana_program::{
    account_info::AccountInfo,
    entrypoint::ProgramResult,
    msg,
    program::{invoke, invoke_signed},
    program_error::ProgramError,
    rent::Rent,
    sysvar::Sysvar,
};
use system_interface::instruction as system_instruction;
use wincode::{
    config::{self, Configuration, DefaultConfig},
    SchemaRead,
};

use crate::{CellHeader, CellId, HashState, Instruction, Operation, UndelegationOutcome};

mod settlement;

pub fn process(program_id: &Pubkey, accounts: &[AccountInfo], data: &[u8]) -> ProgramResult {
    if let Some(data) = data.strip_prefix(&RETURN_DELEGATED_ACCOUNT_DISCRIMINATOR) {
        return return_delegated_account(program_id, accounts, data);
    }
    if let Some(data) = data.strip_prefix(&EXTERNAL_UNDELEGATE_DISCRIMINATOR) {
        return undelegate(program_id, accounts, data);
    }
    let mut remaining = data;
    let instruction =
        <Instruction as SchemaRead<DefaultConfig>>::get(&mut remaining).map_err(|error| {
            msg!("invalid fixture instruction: {}", error);
            ProgramError::InvalidInstructionData
        })?;
    if !remaining.is_empty() && !matches!(instruction, Instruction::HandleResult) {
        return Err(ProgramError::InvalidInstructionData);
    }
    match instruction {
        Instruction::Create { id, space } => create(program_id, accounts, id, space as usize),
        Instruction::Delegate {
            id,
            validator,
            commit_frequency_ms,
        } => delegate(
            program_id,
            accounts,
            id,
            DelegateConfig { validator, commit_frequency_ms },
        ),
        Instruction::Resize { space } => resize(program_id, accounts, space as usize),
        Instruction::Execute { operations, .. } => run(program_id, accounts, &operations),
        Instruction::Action { guard, operations, .. } => {
            let [.., source, _, escrow] = accounts else {
                return Err(ProgramError::NotEnoughAccountKeys);
            };
            if source.key != program_id {
                return Err(ProgramError::IncorrectProgramId);
            }
            if !escrow.is_signer {
                return Err(ProgramError::MissingRequiredSignature);
            }
            let cell = accounts
                .iter()
                .find(|account| account.key == &guard.cell)
                .ok_or(ProgramError::NotEnoughAccountKeys)?;
            if cell.owner != &guard.owner {
                return Err(ProgramError::InvalidAccountOwner);
            }
            run(program_id, accounts, &operations)
        }
        Instruction::HandleResult => settlement::handle_result(accounts, remaining),
        Instruction::DelegateV2 { indices } => delegate_v2(program_id, accounts, &indices),
        Instruction::PrepareDelegateV2 { id } => prepare_delegate_v2(program_id, accounts, id),
        Instruction::InvokeInlineCommit { start, end } => {
            let [source, dlp, commit_accounts @ ..] = accounts else {
                return Err(ProgramError::NotEnoughAccountKeys);
            };
            if dlp.key != &dpi::ID {
                return Err(ProgramError::IncorrectProgramId);
            }
            let data = source
                .try_borrow_data()?
                .get(start as usize..end as usize)
                .ok_or(ProgramError::InvalidInstructionData)?
                .to_vec();
            if !matches!(
                data.first().and_then(|tag| dpi::Instruction::try_from(*tag).ok()),
                Some(dpi::Instruction::CommitInline | dpi::Instruction::CommitManyInline)
            ) {
                return Err(ProgramError::InvalidInstructionData);
            }
            let instruction = SolanaInstruction {
                program_id: dpi::ID,
                accounts: commit_accounts
                    .iter()
                    .map(|account| instruction::AccountMeta {
                        pubkey: *account.key,
                        is_signer: account.is_signer,
                        is_writable: account.is_writable,
                    })
                    .collect(),
                data,
            };
            invoke(&instruction, &accounts[1..])
        }
    }
}

pub(crate) fn info<'a, 'info>(
    accounts: &'a [AccountInfo<'info>],
    index: u16,
) -> Result<&'a AccountInfo<'info>, ProgramError> {
    accounts.get(usize::from(index)).ok_or(ProgramError::NotEnoughAccountKeys)
}

fn update(
    account: &AccountInfo,
    f: impl FnOnce(&mut CellHeader, &mut [u8]) -> ProgramResult,
) -> ProgramResult {
    let mut data = account.try_borrow_mut_data()?;
    let mut cell = CellHeader::try_decode(&data).map_err(|_| ProgramError::InvalidAccountData)?;
    f(&mut cell, CellHeader::payload_mut(&mut data)?)?;
    cell.revision = cell.revision.checked_add(1).ok_or(ProgramError::ArithmeticOverflow)?;
    cell.write(&mut data)
}

pub(crate) fn adjust(account: &AccountInfo, change: i64) -> ProgramResult {
    update(account, |cell, _| {
        cell.value =
            cell.value.checked_add_signed(change).ok_or(ProgramError::ArithmeticOverflow)?;
        Ok(())
    })
}

fn each(
    accounts: &[AccountInfo],
    cells: &[u16],
    mut f: impl FnMut(&AccountInfo) -> ProgramResult,
) -> ProgramResult {
    for &index in cells {
        f(info(accounts, index)?)?;
    }
    Ok(())
}

fn run(program_id: &Pubkey, accounts: &[AccountInfo], operations: &[Operation]) -> ProgramResult {
    for (step, operation) in operations.iter().enumerate() {
        if let Err(error) = apply(program_id, accounts, operation) {
            msg!("batch step {} failed: {:?}", step, error);
            return Err(error);
        }
    }
    Ok(())
}

fn apply(program_id: &Pubkey, accounts: &[AccountInfo], operation: &Operation) -> ProgramResult {
    match operation {
        Operation::Set { cells, value } => each(accounts, cells, |account| {
            update(account, |cell, _| {
                cell.value = *value;
                Ok(())
            })
        })?,
        Operation::Add { cells, change } => {
            each(accounts, cells, |account| adjust(account, *change))?
        }
        Operation::Fill { cells, seed, step } => each(accounts, cells, |account| {
            update(account, |_, payload| {
                CellHeader::fill(payload, *seed, *step);
                Ok(())
            })
        })?,
        Operation::Hash { cells, initial, rounds } => {
            let hash = HashState::chain(*initial, *rounds);
            each(accounts, cells, |account| write_payload(account, &hash))?;
        }
        Operation::FoldHashes { cells, salt, rounds } => {
            let hashes = cells
                .iter()
                .map(|&index| {
                    let data = info(accounts, index)?.try_borrow_data()?;
                    CellHeader::payload(&data)?
                        .first_chunk::<{ HashState::SIZE }>()
                        .copied()
                        .ok_or(ProgramError::AccountDataTooSmall)
                })
                .collect::<Result<Vec<[u8; 32]>, ProgramError>>()?;
            let hash = HashState::fold(*salt, &hashes, *rounds);
            each(accounts, cells, |account| write_payload(account, &hash))?;
        }
        Operation::Copy { sources, destinations } => {
            if sources.is_empty() {
                return Err(ProgramError::NotEnoughAccountKeys);
            }
            for (position, &destination) in destinations.iter().enumerate() {
                let source = info(accounts, sources[position % sources.len()])?;
                let destination = info(accounts, destination)?;
                if source.key == destination.key {
                    update(destination, |_, _| Ok(()))?;
                    continue;
                }
                let source = source.try_borrow_data()?;
                let source = CellHeader::payload(&source)?;
                update(destination, |_, payload| {
                    let len = source.len().min(payload.len());
                    payload[..len].copy_from_slice(&source[..len]);
                    Ok(())
                })?;
            }
        }
        Operation::SumSizes { output, inputs } => {
            let mut sum = 0u64;
            for &index in inputs {
                sum += info(accounts, index)?.data_len() as u64;
            }
            write_payload(info(accounts, *output)?, &sum.to_le_bytes())?;
        }
        Operation::Inspect { accounts: indices, hash } => each(accounts, indices, |account| {
            if *hash {
                msg!(
                    "CellObservation: {} {} {} {}",
                    account.owner,
                    account.data_len(),
                    account.lamports(),
                    solana_program::hash::hash(&account.try_borrow_data()?)
                );
            } else {
                msg!(
                    "CellObservation: {} {} {}",
                    account.owner,
                    account.data_len(),
                    account.lamports()
                );
            }
            Ok(())
        })?,
        Operation::FillBytes { account, byte } => {
            info(accounts, *account)?.try_borrow_mut_data()?.fill(*byte)
        }
        Operation::Undelegation { cells, outcome } => each(accounts, cells, |account| {
            update(account, |cell, _| {
                cell.undelegation = *outcome;
                Ok(())
            })
        })?,
        Operation::Invoke {
            program,
            accounts: metas,
            data,
            signers,
        } => {
            let program = info(accounts, *program)?;
            let instruction = SolanaInstruction {
                program_id: *program.key,
                data: data.clone(),
                accounts: metas
                    .iter()
                    .map(|meta| Ok(meta.resolve(*info(accounts, meta.index)?.key)))
                    .collect::<Result<_, ProgramError>>()?,
            };
            let mut infos = metas
                .iter()
                .map(|meta| info(accounts, meta.index).cloned())
                .collect::<Result<Vec<_>, _>>()?;
            infos.push(program.clone());
            let seeds: Vec<_> = signers
                .iter()
                .map(|id| (id.authority, id.index.to_le_bytes(), [id.pda(program_id).1]))
                .collect();
            let slices: Vec<_> = seeds
                .iter()
                .map(|(authority, index, bump)| {
                    [CellId::SEED, authority.as_ref(), index.as_slice(), bump.as_slice()]
                })
                .collect();
            let slices: Vec<_> = slices.iter().map(|seed| seed.as_slice()).collect();
            invoke_signed(&instruction, &infos, &slices)?;
        }
        Operation::Settle(settlement) => settlement::invoke(program_id, accounts, settlement)?,
        Operation::TransferFromEscrow { destination, system, amount } => {
            let escrow = accounts.last().ok_or(ProgramError::NotEnoughAccountKeys)?;
            if !escrow.is_signer {
                return Err(ProgramError::MissingRequiredSignature);
            }
            let destination = info(accounts, *destination)?;
            let system = info(accounts, *system)?;
            invoke(
                &system_instruction::transfer(escrow.key, destination.key, *amount),
                &[escrow.clone(), destination.clone(), system.clone()],
            )?;
        }
        Operation::ResizeBytes { account, length, byte } => {
            let account = info(accounts, *account)?;
            account.resize(*length as usize)?;
            if let Some(first) = account.try_borrow_mut_data()?.first_mut() {
                *first = *byte;
            }
        }
        Operation::Log(message) => msg!("{}", message),
        Operation::Fail(code) => return Err(ProgramError::Custom(*code)),
    }
    Ok(())
}

fn write_payload(account: &AccountInfo, bytes: &[u8]) -> ProgramResult {
    update(account, |_, payload| {
        payload
            .get_mut(..bytes.len())
            .ok_or(ProgramError::AccountDataTooSmall)?
            .copy_from_slice(bytes);
        Ok(())
    })
}

fn create(
    program_id: &Pubkey,
    accounts: &[AccountInfo],
    id: CellId,
    space: usize,
) -> ProgramResult {
    let [payer, authority, cell, system] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    if !authority.is_signer || authority.key != &id.authority {
        return Err(ProgramError::MissingRequiredSignature);
    }
    if space < CellHeader::SIZE {
        return Err(ProgramError::AccountDataTooSmall);
    }
    let (pda, bump) = id.pda(program_id);
    if cell.key != &pda {
        return Err(ProgramError::InvalidSeeds);
    }
    create_pda(
        cell,
        program_id,
        space,
        &[&[CellId::SEED, id.authority.as_ref(), &id.index.to_le_bytes(), &[bump]]],
        system,
        payer,
        true,
    )?;
    CellHeader::new(id).write(&mut cell.try_borrow_mut_data()?)
}

fn delegate(
    program_id: &Pubkey,
    accounts: &[AccountInfo],
    id: CellId,
    config: DelegateConfig,
) -> ProgramResult {
    let [payer, pda, owner_program, buffer, delegation_record, delegation_metadata, delegation_program, system_program, authority] =
        accounts
    else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    if authority.key != &id.authority || !authority.is_signer {
        return Err(ProgramError::MissingRequiredSignature);
    }
    if pda.key != &id.pda(program_id).0 {
        return Err(ProgramError::InvalidSeeds);
    }
    let cell = CellHeader::try_decode(&pda.try_borrow_data()?)
        .map_err(|_| ProgramError::InvalidAccountData)?;
    if cell.id != id {
        return Err(ProgramError::InvalidSeeds);
    }
    let delegate = if config.validator == Some(sdk_ids::system_program::ID) {
        sdk::cpi::delegate_account_with_any_validator
    } else {
        delegate_account
    };
    delegate(
        DelegateAccounts {
            payer,
            pda,
            owner_program,
            buffer,
            delegation_record,
            delegation_metadata,
            delegation_program,
            system_program,
        },
        &[CellId::SEED, id.authority.as_ref(), &id.index.to_le_bytes()],
        config,
    )
}

fn delegate_v2(program_id: &Pubkey, accounts: &[AccountInfo], indices: &[u64]) -> ProgramResult {
    let inline_account_count = 8 + 2 * indices.len();
    let staged_account_count = inline_account_count + 1;
    if indices.is_empty() || ![inline_account_count, staged_account_count].contains(&accounts.len())
    {
        return Err(ProgramError::NotEnoughAccountKeys);
    }
    let [payer, owner, cluster, protocol_fee_vault, surplus_vault, remaining @ ..] = accounts
    else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    let (source_buffer, remaining) = if accounts.len() == staged_account_count {
        let [source_buffer, remaining @ ..] = remaining else {
            return Err(ProgramError::NotEnoughAccountKeys);
        };
        (Some(source_buffer), remaining)
    } else {
        (None, remaining)
    };
    let [system, remaining @ ..] = remaining else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    let (account_pairs, tail) = remaining.split_at(2 * indices.len());
    let [dlp, authority] = tail else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    if !authority.is_signer {
        return Err(ProgramError::MissingRequiredSignature);
    }
    if owner.key != program_id
        || dlp.key != &dpi::id()
        || system.key != &sdk_ids::system_program::ID
    {
        return Err(ProgramError::IncorrectProgramId);
    }

    let ids: Vec<_> = indices.iter().map(|index| CellId::new(*authority.key, *index)).collect();
    let index_bytes: Vec<_> = indices.iter().map(|index| index.to_le_bytes()).collect();
    let bumps: Vec<_> = ids.iter().map(|id| [id.pda(program_id).1]).collect();
    let cell_signers: Vec<[&[u8]; 4]> = ids
        .iter()
        .zip(&index_bytes)
        .zip(&bumps)
        .map(|((id, index), bump)| [CellId::SEED, id.authority.as_ref(), index, bump])
        .collect();

    for (id, account_pair) in ids.iter().zip(account_pairs.chunks_exact(2)) {
        let [cell, _state] = account_pair else {
            return Err(ProgramError::NotEnoughAccountKeys);
        };
        let address = id.pda(program_id).0;
        if cell.key != &address || cell.owner != program_id {
            return Err(ProgramError::InvalidSeeds);
        }
        if CellHeader::try_decode(&cell.try_borrow_data()?)
            .map_err(|_| ProgramError::InvalidAccountData)?
            .id
            != *id
        {
            return Err(ProgramError::InvalidSeeds);
        }
    }

    let entries: Vec<_> = account_pairs
        .chunks_exact(2)
        .zip(&cell_signers)
        .map(|(account_pair, signer_seeds)| {
            let [delegated_account, delegation_state] = account_pair else {
                return Err(ProgramError::NotEnoughAccountKeys);
            };
            Ok(DelegateEntryV2 {
                delegated_account,
                delegation_state,
                signer_seeds,
            })
        })
        .collect::<Result<_, ProgramError>>()?;
    delegate_accounts_v2(
        DelegateAccountsV2 {
            payer,
            owner_program: owner,
            delegation_cluster: cluster,
            protocol_fee_vault,
            surplus_vault,
            source_buffer,
            system_program: system,
            delegation_program: dlp,
        },
        &entries,
    )
}

fn prepare_delegate_v2(program_id: &Pubkey, accounts: &[AccountInfo], id: CellId) -> ProgramResult {
    let [payer, cell, owner_program, buffer, system_program] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    if owner_program.key != program_id
        || cell.key != &id.pda(program_id).0
        || CellHeader::try_decode(&cell.try_borrow_data()?)
            .map_err(|_| ProgramError::InvalidAccountData)?
            .id
            != id
    {
        return Err(ProgramError::InvalidSeeds);
    }
    let buffer_prefix = [sdk::delegation::DELEGATION_BUFFER_SEED, cell.key.as_ref()];
    let buffer_bump = [Pubkey::find_program_address(&buffer_prefix, program_id).1];
    let buffer_seeds = [buffer_prefix[0], buffer_prefix[1], buffer_bump.as_slice()];
    grow_account(
        program_id,
        buffer,
        Some(&buffer_seeds),
        cell.data_len(),
        payer,
        system_program,
    )
}

fn resize(program_id: &Pubkey, accounts: &[AccountInfo], space: usize) -> ProgramResult {
    let [payer, cell, system] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    if !payer.is_signer {
        return Err(ProgramError::MissingRequiredSignature);
    }
    if space < CellHeader::SIZE {
        return Err(ProgramError::AccountDataTooSmall);
    }
    let state = CellHeader::try_decode(&cell.try_borrow_data()?)
        .map_err(|_| ProgramError::InvalidAccountData)?;
    if cell.key != &state.id.pda(program_id).0 {
        return Err(ProgramError::InvalidSeeds);
    }
    let required = Rent::get()?.minimum_balance(space);
    if cell.lamports() < required {
        invoke(
            &system_instruction::transfer(payer.key, cell.key, required - cell.lamports()),
            &[payer.clone(), cell.clone(), system.clone()],
        )?;
    }
    cell.resize(space)?;
    update(cell, |_, _| Ok(()))
}

fn undelegate(program_id: &Pubkey, accounts: &[AccountInfo], data: &[u8]) -> ProgramResult {
    let [cell, buffer, payer, system, ..] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    let seeds = config::deserialize_exact::<Vec<Vec<u8>>, _>(
        data,
        Configuration::default().with_length_encoding::<u32>(),
    )
    .map_err(|_| ProgramError::InvalidInstructionData)?;
    undelegate_account(cell, program_id, buffer, payer, system, seeds)?;
    let state = CellHeader::try_decode(&cell.try_borrow_data()?)
        .map_err(|_| ProgramError::InvalidAccountData)?;
    if state.undelegation == UndelegationOutcome::Reject {
        return Err(ProgramError::Custom(111));
    }
    Ok(())
}

fn return_delegated_account(
    program_id: &Pubkey,
    accounts: &[AccountInfo],
    data: &[u8],
) -> ProgramResult {
    let [cell, delegation_state, ..] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };
    let Some((&state_bump, source_range)) = data.split_first() else {
        return Err(ProgramError::InvalidInstructionData);
    };
    if !matches!(source_range.len(), 0 | 8) {
        return Err(ProgramError::InvalidInstructionData);
    }
    if cell.owner != program_id
        || !cell.is_writable
        || !delegation_state.is_signer
        || delegation_state.owner != &dpi::id()
        || delegation_state.key != &dpi::delegation_state_pda_from_bump(cell.key, state_bump)
    {
        return Err(ProgramError::InvalidAccountData);
    }

    let source = if source_range.is_empty() {
        delegation_state
    } else {
        accounts.get(2).ok_or(ProgramError::NotEnoughAccountKeys)?
    };
    let (source_offset, source_len) = if source_range.is_empty() {
        (0, source.data_len())
    } else {
        let (offset, len) = source_range.split_at(4);
        (
            u32::from_le_bytes(offset.try_into().unwrap()) as usize,
            u32::from_le_bytes(len.try_into().unwrap()) as usize,
        )
    };
    let source_end =
        source_offset.checked_add(source_len).ok_or(ProgramError::InvalidAccountData)?;
    let source = source.try_borrow_data()?;
    let bytes = source.get(source_offset..source_end).ok_or(ProgramError::InvalidAccountData)?;
    if cell.data_len() != bytes.len() {
        return Err(ProgramError::InvalidAccountData);
    }
    cell.try_borrow_mut_data()?.copy_from_slice(bytes);

    let state = CellHeader::try_decode(&cell.try_borrow_data()?)
        .map_err(|_| ProgramError::InvalidAccountData)?;
    if state.undelegation == UndelegationOutcome::Reject {
        return Err(ProgramError::Custom(111));
    }
    Ok(())
}

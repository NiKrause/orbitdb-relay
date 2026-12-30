// Shared by every test file. The storage limit is on at 90 % by default; on a
// developer machine whose disk is that full it would freeze every relay a test
// starts. Tests that exercise it pass their own limits and disk figures.
process.env.RELAY_STORAGE_HIGH_WATER_PERCENT ??= '0'

module.exports = {}

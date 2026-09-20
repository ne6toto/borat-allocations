import { Component, input } from '@angular/core';
import { Allocation } from '../allocation';
import { AllocationTile } from '../allocation-tile/allocation-tile';

@Component({
  selector: 'app-allocation-results',
  imports: [AllocationTile],
  templateUrl: './allocation-results.html',
  styleUrl: './allocation-results.scss'
})
export class AllocationResults {

  allocationList = input.required<Allocation[]>();
}

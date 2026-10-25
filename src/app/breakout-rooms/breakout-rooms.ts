import { Component, ChangeDetectionStrategy, inject, ChangeDetectorRef } from '@angular/core';
import { AllocationResults } from '../allocation-results/allocation-results';
import { Allocation } from '../allocation';
import { AllocatingService } from '../allocating.service';

@Component({
  selector: 'app-breakout-rooms',
  imports: [AllocationResults],
  templateUrl: './breakout-rooms.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  styleUrl: './breakout-rooms.scss'
})
export class BreakoutRooms {

  allocatingService: AllocatingService = inject(AllocatingService);
  changeDetectorRef: ChangeDetectorRef = inject(ChangeDetectorRef);
  allocations: Allocation[]  | undefined;
  filteredAllocationList: Allocation[];

  constructor() {
    this.allocations = [];
    this.filteredAllocationList = this.allocations;
  }
  

  filterResults(numberOfParticipants: string) {
    if (!numberOfParticipants) {
      this.filteredAllocationList = [];
      return;
    }
    this.allocatingService.getAllocationsByParticipants(parseInt(numberOfParticipants)).then((allocations) => {
      this.filteredAllocationList = allocations.map((allocation) => new Allocation(allocation));
      this.changeDetectorRef.markForCheck();
      console.log(this.filteredAllocationList);
    });
  }
} 
